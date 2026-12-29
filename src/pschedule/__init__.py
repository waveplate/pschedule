"""
This is a fork of Dan Bader's `schedule` library (https://github.com/dbader/schedule)

Original project description:

    An in-process scheduler for periodic jobs that uses the builder pattern
    for configuration. Schedule lets you run Python functions (or any other
    callable) periodically at pre-determined intervals using a simple,
    human-friendly syntax.

`pschedule` extends the original library with the following features:

Persistence
    - Jobs are persistent by default, allowing them to survive application restarts. For example:

        import schedule
        timers = pschedule.Scheduler(store='.jobs')  # create or load fs-backed key/value store
        result1 = timers.every(10).seconds.do(job1)  # job1 is persisted to disk
        result2 = timers.every(2).minutes.do(job2)   # job2 is persisted to disk



    - The Scheduler and Job objects are represented on disk in a sysfs-like directory structure:      

By default, jobs will persist to a sysfs-like directory structure

Usage:
    >>> import schedule
    >>> import time

    >>> def job(message='stuff'):
    >>>     print("I'm working on:", message)

    >>> schedule.every(10).minutes.do(job)
    >>> schedule.every(5).to(10).days.do(job)
    >>> schedule.every().hour.do(job, message='things')
    >>> schedule.every().day.at("10:30").do(job)

    >>> while True:
    >>>     schedule.run_pending()
    >>>     time.sleep(1)
"""

from collections.abc import Hashable
import contextlib
import datetime
import functools
import importlib
import json
import logging
import os
import random
import re
import shutil
import threading
import time
from typing import Any, Dict, Iterable, List, Optional, Set, Callable, Union, TextIO

logger = logging.getLogger("schedule")
persistence_logger = logging.getLogger("schedule.persistence")


def get_full_callable_path(func: Callable) -> str:
    """Return dotted path for a callable."""
    module = getattr(func, "__module__", None)
    qualname = getattr(func, "__qualname__", None)
    if module and qualname:
        return f"{module}.{qualname}"
    return getattr(func, "__name__", "unknown")


def resolve_callable(dotted_path: str) -> Callable:
    """Resolve and return a callable from its dotted path."""
    parts = dotted_path.split(".")
    for index in range(len(parts), 0, -1):
        module_path = ".".join(parts[:index])
        attributes = parts[index:]
        try:
            module = importlib.import_module(module_path)
        except ModuleNotFoundError:
            continue

        obj: Any = module
        try:
            for attr in attributes:
                obj = getattr(obj, attr)
        except AttributeError:
            continue

        if callable(obj):
            return obj
        raise ValueError(f"'{dotted_path}' is not callable")
    raise ValueError(f"Could not resolve callable '{dotted_path}'")


class _PersistenceStore:
    """Filesystem-backed persistence for scheduled jobs."""

    def __init__(self, root: str) -> None:
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)

    def job_path(self, job_id: str) -> str:
        return os.path.join(self.root, job_id)

    def list_job_ids(self) -> Set[str]:
        entries: Set[str] = set()
        try:
            for entry in os.listdir(self.root):
                path = self.job_path(entry)
                if os.path.isdir(path):
                    entries.add(entry)
        except FileNotFoundError:
            pass
        return entries

    def save_job(
        self,
        job_id: str,
        interval: Union[int, float],
        unit: str,
        func_path: str,
        args: List[Any],
        kwargs: Dict[str, Any],
        run_once: bool,
        tags: Set[Hashable],
    ) -> None:
        path = self.job_path(job_id)
        os.makedirs(path, exist_ok=True)

        self._write_text(path, "interval", str(interval))
        self._write_text(path, "unit", unit)
        self._write_text(path, "func_name", func_path)
        self._write_text(path, "args", json.dumps(args or []))
        self._write_text(path, "kwargs", json.dumps(kwargs or {}))
        self._write_text(path, "run_once", "1" if run_once else "0")
        self.persist_tags(job_id, tags)

    def persist_tags(self, job_id: str, tags: Set[Hashable]) -> None:
        path = self.job_path(job_id)
        os.makedirs(path, exist_ok=True)
        tags_dir = os.path.join(path, "tags")

        if not tags:
            if os.path.isdir(tags_dir):
                shutil.rmtree(tags_dir, ignore_errors=True)
            return

        os.makedirs(tags_dir, exist_ok=True)
        desired = {str(tag) for tag in tags}
        existing = set(os.listdir(tags_dir)) if os.path.isdir(tags_dir) else set()

        for tag in desired - existing:
            open(os.path.join(tags_dir, tag), "w").close()
        for stale in existing - desired:
            try:
                os.remove(os.path.join(tags_dir, stale))
            except FileNotFoundError:
                continue

    def delete_job(self, job_id: str) -> None:
        shutil.rmtree(self.job_path(job_id), ignore_errors=True)

    def load_jobs(self) -> List[Dict[str, Any]]:
        jobs: List[Dict[str, Any]] = []
        for job_id in sorted(self.list_job_ids()):
            path = self.job_path(job_id)
            try:
                interval = self._read_float(path, "interval")
                unit = self._read_text(path, "unit")
                func_name = self._read_text(path, "func_name")
                args = json.loads(self._read_text(path, "args"))
                kwargs = json.loads(self._read_text(path, "kwargs"))
                run_once = self._read_text(path, "run_once").strip() == "1"

                tags_dir = os.path.join(path, "tags")
                tags = sorted(os.listdir(tags_dir)) if os.path.isdir(tags_dir) else []
            except (OSError, ValueError, json.JSONDecodeError) as exc:
                persistence_logger.warning("Skipping job %s: %s", job_id, exc)
                continue

            jobs.append(
                {
                    "id": job_id,
                    "interval": interval,
                    "unit": unit,
                    "func_name": func_name,
                    "args": args,
                    "kwargs": kwargs,
                    "run_once": run_once,
                    "tags": tags,
                }
            )
        return jobs

    def _write_text(self, path: str, name: str, content: str) -> None:
        with open(os.path.join(path, name), "w") as handle:
            handle.write(content)

    def _read_text(self, path: str, name: str) -> str:
        with open(os.path.join(path, name)) as handle:
            return handle.read().strip()

    def _read_float(self, path: str, name: str) -> Union[int, float]:
        text = self._read_text(path, name)
        try:
            return int(text)
        except ValueError:
            return float(text)


class ScheduleError(Exception):
    """Base schedule exception"""

    pass


class ScheduleValueError(ScheduleError):
    """Base schedule value error"""

    pass


class IntervalError(ScheduleValueError):
    """An improper interval was used"""

    pass


class CancelJob:
    """
    Can be returned from a job to unschedule itself.
    """

    pass


class Scheduler:
    """
    Objects instantiated by the :class:`Scheduler <Scheduler>` are
    factories to create jobs, keep record of scheduled jobs and
    handle their execution.
    """

    def __init__(
        self,
        store: Optional[str] = None,
        *,
        interval: float = 1.0,
        watch: bool = False,
        watch_mode: str = "poll",
        watch_interval: float = 1.0,
    ) -> None:
        self.jobs: List[Job] = []
        self.store: Optional[str] = None
        self._store: Optional[_PersistenceStore] = None
        self.persisted_ids: Set[str] = set()
        self.active_ids: Set[str] = set()
        self._jobs_by_id: Dict[str, "Job"] = {}
        self.available_funcs: Dict[str, Callable] = {}
        self._restoring: bool = False
        self._watch_enabled = bool(watch)
        self._watch_mode = "poll" if not watch else watch_mode.lower()
        if self._watch_mode not in {"poll", "event"}:
            raise ValueError("watch_mode must be 'poll' or 'event'")
        self._watch_interval = float(watch_interval)
        if self._watch_mode == "poll" and self._watch_interval <= 0:
            raise ValueError("watch_interval must be greater than 0 for poll mode")
        self._watch_stop_event = threading.Event()
        self._watch_thread: Optional[threading.Thread] = None
        self._persist_snapshot: Dict[str, Any] = {}
        self._syncing_disk = False
        self._run_interval: float = float(interval)
        if self._run_interval <= 0:
            raise ValueError("Scheduler interval must be greater than 0")
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        if store is not None:
            self.enable_persistence(store)
        if self._watch_enabled:
            self._ensure_watcher()

    @property
    def persistence_enabled(self) -> bool:
        return self._store is not None

    def run_pending(self) -> None:
        """
        Run all jobs that are scheduled to run.

        Please note that it is *intended behavior that run_pending()
        does not run missed jobs*. For example, if you've registered a job
        that should run every minute and you only call run_pending()
        in one hour increments then your job won't be run 60 times in
        between but only once.
        """
        if self._watch_enabled:
            self._sync_with_disk()
        runnable_jobs = (job for job in self.jobs if job.should_run)
        for job in sorted(runnable_jobs):
            self._run_job(job)

    def run_all(self, delay_seconds: int = 0) -> None:
        """
        Run all jobs regardless if they are scheduled to run or not.

        A delay of `delay` seconds is added between each job. This helps
        distribute system load generated by the jobs more evenly
        over time.

        :param delay_seconds: A delay added between every executed job
        """
        logger.debug(
            "Running *all* %i jobs with %is delay in between",
            len(self.jobs),
            delay_seconds,
        )
        for job in self.jobs[:]:
            self._run_job(job)
            time.sleep(delay_seconds)

    def get_jobs(self, tag: Optional[Hashable] = None) -> List["Job"]:
        """
        Gets scheduled jobs marked with the given tag, or all jobs
        if tag is omitted.

        :param tag: An identifier used to identify a subset of
                    jobs to retrieve
        """
        if tag is None:
            return self.jobs[:]
        else:
            return [job for job in self.jobs if tag in job.tags]

    def clear(self, tag: Optional[Hashable] = None, persist: bool = False) -> None:
        """
        Deletes scheduled jobs marked with the given tag, or all jobs
        if tag is omitted.

        :param tag: An identifier used to identify a subset of jobs to delete
        :param persist: When True and persistence is enabled, also delete
                        on-disk metadata for the cleared jobs.
        """
        removed_jobs = [
            job for job in self.jobs if tag is None or tag in job.tags
        ]

        if not removed_jobs:
            return

        logger.debug(
            "Deleting %d job(s)%s",
            len(removed_jobs),
            " tagged '%s'" % tag if tag is not None else "",
        )

        for job in removed_jobs:
            job_id = getattr(job, "job_id", None)
            self.cancel_job(job)
            if self.persistence_enabled:
                self._forget_job(job_id, remove_persist=True)

        if self.persistence_enabled:
            self.persisted_ids = set(self._store.list_job_ids()) if self._store else set()

    def cancel_job(self, job: "Job") -> None:
        """
        Delete a scheduled job.

        :param job: The job to be unscheduled
        """
        job_id = getattr(job, "job_id", None)
        if self._remove_job_from_memory(job):
            if self.persistence_enabled:
                self._forget_job(job_id, remove_persist=getattr(job, "run_once", False))

    def every(self, interval: int = 1) -> "Job":
        """
        Schedule a new periodic job.

        :param interval: A quantity of a certain time unit
        :return: An unconfigured :class:`Job <Job>`
        """
        job = Job(interval, self)
        return job

    def _run_job(self, job: "Job") -> None:
        ret = job.run()
        if isinstance(ret, CancelJob) or ret is CancelJob:
            self.cancel_job(job)

    def enable_persistence(self, store: str = ".jobs", restore: bool = True) -> None:
        """Enable filesystem-backed persistence for this scheduler."""
        store_abs = os.path.abspath(store)
        if self._store is not None and self.store == store_abs:
            return

        self.store = store_abs
        self._store = _PersistenceStore(store_abs)
        self.persisted_ids = set(self._store.list_job_ids())
        self._rebuild_indexes()

        if restore:
            self.restore_jobs()
        self._refresh_snapshot_from_disk()
        if self._watch_enabled:
            self._ensure_watcher()

    def _resolve_job_id(
        self,
        candidate: Optional[Hashable],
        id_fn: Optional[Callable[[], Hashable]],
    ) -> str:
        if isinstance(candidate, str) and candidate:
            return candidate
        if callable(id_fn):
            resolved = id_fn()
            if not isinstance(resolved, str) or not resolved:
                raise ValueError("'id_fn' must return a non-empty string")
            return resolved
        raise ValueError("Job must have a unique 'id' or 'id_fn' callable")

    def _job_is_active(self, job_id: str) -> bool:
        return isinstance(job_id, str) and job_id in self._jobs_by_id

    def _get_job_by_id(self, job_id: str) -> Optional["Job"]:
        if not isinstance(job_id, str):
            return None
        return self._jobs_by_id.get(job_id)

    def _register_persistent_job(self, job: "Job") -> None:
        if not self.persistence_enabled or self._store is None:
            return
        job_id = job.job_id
        if not isinstance(job_id, str):
            raise ValueError("Persistent jobs must define a string job_id")

        self._jobs_by_id[job_id] = job
        self.active_ids.add(job_id)

        payload = self._build_payload_from_job(job)
        normalized = self._normalize_payload(payload)

        if not self._syncing_disk:
            func_path = payload["func_name"]
            unit = payload["unit"]
            self._store.save_job(
                job_id,
                payload["interval"],
                unit,
                func_path,
                payload["args"],
                payload["kwargs"],
                payload["run_once"],
                set(payload["tags"]),
            )

            if job_id not in self.persisted_ids:
                self.persisted_ids.add(job_id)
                persistence_logger.info(
                    "Created new job '%s' with tags %s", job_id, list(job.tags) or []
                )

        self._persist_snapshot[job_id] = normalized

    def _remove_job_from_memory(self, job: "Job") -> bool:
        try:
            self.jobs.remove(job)
        except ValueError:
            logger.debug('Cancelling not-scheduled job "%s"', str(job))
            return False
        else:
            logger.debug('Cancelling job "%s"', str(job))
            return True

    def _persist_tags(self, job_id: Optional[str], tags: Set[Hashable]) -> None:
        if (
            self.persistence_enabled
            and self._store is not None
            and isinstance(job_id, str)
        ):
            self._store.persist_tags(job_id, tags)

    def _forget_job(self, job_id: Optional[str], remove_persist: bool = False) -> None:
        if not isinstance(job_id, str):
            return
        self._jobs_by_id.pop(job_id, None)
        self.active_ids.discard(job_id)
        self._persist_snapshot.pop(job_id, None)
        if remove_persist:
            if self._store is not None:
                self._store.delete_job(job_id)
            self.persisted_ids.discard(job_id)
            persistence_logger.info("Run-once job '%s' completed and removed", job_id)

    def _build_payload_from_job(self, job: "Job") -> Dict[str, Any]:
        return {
            "id": job.job_id,
            "interval": job.interval,
            "unit": job.unit or "seconds",
            "func_name": job._callable_path
            or get_full_callable_path(getattr(job.job_func, "func", job.job_func)),
            "args": list(job._persist_args),
            "kwargs": dict(job._persist_kwargs),
            "run_once": job.run_once,
            "tags": sorted(job.tags),
        }

    def _normalize_payload(self, payload: Dict[str, Any]) -> Any:
        return (
            float(payload["interval"]),
            str(payload["unit"]),
            payload["func_name"],
            json.dumps(payload["args"], sort_keys=True),
            json.dumps(payload["kwargs"], sort_keys=True),
            bool(payload["run_once"]),
            tuple(sorted(payload["tags"])),
        )

    def save_job(
        self,
        job_id: str,
        interval: Union[int, float],
        unit: str,
        func_name: str,
        args: Optional[List[Any]] = None,
        kwargs: Optional[Dict[str, Any]] = None,
        run_once: bool = False,
        tags: Optional[Iterable[Hashable]] = None,
    ) -> str:
        if not self.persistence_enabled or self._store is None:
            raise ScheduleError("Persistence is not enabled for this scheduler")
        tags_set = set(tags or [])
        self._store.save_job(
            job_id,
            interval,
            unit,
            func_name,
            list(args or []),
            dict(kwargs or {}),
            run_once,
            tags_set,
        )
        self.persisted_ids.add(job_id)
        self._persist_snapshot[job_id] = self._normalize_payload(
            {
                "id": job_id,
                "interval": interval,
                "unit": unit,
                "func_name": func_name,
                "args": list(args or []),
                "kwargs": dict(kwargs or {}),
                "run_once": run_once,
                "tags": sorted(tags_set),
            }
        )
        return self._store.job_path(job_id)

    def load_jobs_on_disk(self) -> List[Dict[str, Any]]:
        if not self.persistence_enabled or self._store is None:
            return []
        return self._store.load_jobs()

    def job_path(self, job_id: str) -> str:
        if not self.persistence_enabled or self._store is None:
            raise ScheduleError("Persistence is not enabled for this scheduler")
        return self._store.job_path(job_id)

    def restore_jobs(self) -> None:
        if not self.persistence_enabled or self._store is None:
            return

        if self._restoring:
            return

        self._restoring = True
        try:
            for payload in self.load_jobs_on_disk():
                job_id = payload["id"]

                if self._job_is_active(job_id):
                    persistence_logger.info(
                        "Job '%s' already active, skipping restore", job_id
                    )
                    continue

                func_path = payload["func_name"]
                try:
                    func = resolve_callable(func_path)
                except ValueError as exc:
                    func = self.available_funcs.get(func_path) or self.available_funcs.get(
                        func_path.split(".")[-1]
                    )
                    if func is None:
                        persistence_logger.warning(
                            "Cannot restore job '%s': %s", job_id, exc
                        )
                        continue

                job_builder = self.every(payload["interval"])
                try:
                    unit_attr = getattr(job_builder, payload["unit"])
                except AttributeError:
                    persistence_logger.warning(
                        "Cannot restore job '%s': unsupported unit '%s'",
                        job_id,
                        payload["unit"],
                    )
                    continue

                configured = unit_attr() if callable(unit_attr) else unit_attr
                job_kwargs = dict(payload["kwargs"])
                job_kwargs["id"] = job_id
                job_kwargs["run_once"] = payload["run_once"]

                try:
                    job = configured.do(func, *payload["args"], **job_kwargs)
                except ValueError as exc:
                    persistence_logger.warning(
                        "Cannot restore job '%s': %s", job_id, exc
                    )
                    continue

                for tag in payload["tags"]:
                    job.tag(tag)

                persistence_logger.info("Restored job '%s'", job_id)
        finally:
            self._restoring = False

    def _refresh_snapshot_from_disk(self) -> None:
        if not self.persistence_enabled or self._store is None:
            self._persist_snapshot = {}
            self.persisted_ids = set()
            return

        payloads = self.load_jobs_on_disk()
        self._persist_snapshot = {
            payload["id"]: self._normalize_payload(payload)
            for payload in payloads
        }
        self.persisted_ids = {payload["id"] for payload in payloads}

    def _instantiate_payload(self, payload: Dict[str, Any]) -> None:
        func_path = payload["func_name"]
        try:
            func = resolve_callable(func_path)
        except ValueError as exc:
            func = self.available_funcs.get(func_path) or self.available_funcs.get(
                func_path.split(".")[-1]
            )
            if func is None:
                persistence_logger.warning(
                    "Cannot restore job '%s': %s", payload["id"], exc
                )
                return

        job_builder = self.every(payload["interval"])
        try:
            unit_attr = getattr(job_builder, payload["unit"])
        except AttributeError:
            persistence_logger.warning(
                "Cannot restore job '%s': unsupported unit '%s'",
                payload["id"],
                payload["unit"],
            )
            return

        configured = unit_attr() if callable(unit_attr) else unit_attr
        job_kwargs = dict(payload["kwargs"])
        job_kwargs["id"] = payload["id"]
        job_kwargs["run_once"] = payload["run_once"]

        job = configured.do(func, *payload["args"], **job_kwargs)
        for tag in payload["tags"]:
            job.tag(tag)

    def _sync_with_disk(self) -> None:
        if (
            not self.persistence_enabled
            or self._store is None
            or self._restoring
        ):
            return
        if self._syncing_disk:
            return

        self._syncing_disk = True
        try:
            payloads = {payload["id"]: payload for payload in self.load_jobs_on_disk()}
            current_snapshot = {
                job_id: self._normalize_payload(payload)
                for job_id, payload in payloads.items()
            }

            # Remove jobs missing on disk
            for job_id in list(self._jobs_by_id.keys()):
                if job_id not in payloads:
                    job = self._jobs_by_id[job_id]
                    self._remove_job_from_memory(job)
                    self._forget_job(job_id, remove_persist=False)

            # Add or update jobs
            for job_id, payload in payloads.items():
                normalized = current_snapshot[job_id]
                if job_id not in self._persist_snapshot:
                    self._instantiate_payload(payload)
                    continue
                if self._persist_snapshot[job_id] != normalized:
                    job = self._jobs_by_id.get(job_id)
                    if job is not None:
                        self._remove_job_from_memory(job)
                        self._forget_job(job_id, remove_persist=False)
                    self._instantiate_payload(payload)

            self._persist_snapshot = current_snapshot
            self.persisted_ids = set(payloads.keys())
        finally:
            self._syncing_disk = False

    def _rebuild_indexes(self) -> None:
        self._jobs_by_id = {}
        self.active_ids = set()
        for job in self.jobs:
            if isinstance(job.job_id, str):
                self._jobs_by_id[job.job_id] = job
                self.active_ids.add(job.job_id)

    def register_func(self, func: Callable) -> Callable:
        path = get_full_callable_path(func)
        self.available_funcs[path] = func
        self.available_funcs[func.__name__] = func
        return func

    def set_interval(self, interval: float) -> None:
        interval = float(interval)
        if interval <= 0:
            raise ValueError("Scheduler interval must be greater than 0")
        self._run_interval = interval

    def _run(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.run_pending()
            except Exception:
                logging.getLogger(__name__).exception("Unhandled scheduler-loop error; continuing")
            if self._stop_event.wait(self._run_interval):
                break

    def start(self) -> threading.Thread:
        """Start the scheduler loop in a background daemon thread."""
        if self._thread and self._thread.is_alive():
            return self._thread

        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run,
            daemon=True,
            name=f"schedule.Scheduler[{id(self)}]",
        )
        self._thread.start()
        return self._thread

    def stop(self) -> None:
        """Signal the background scheduler loop to stop and wait for it."""
        self._stop_event.set()
        thread = self._thread
        if thread and thread.is_alive():
            thread.join()
        self._thread = None

    def is_running(self) -> bool:
        thread = self._thread
        return bool(thread and thread.is_alive())

    def shutdown(self) -> None:
        """Stop scheduler execution and any watcher threads."""
        self.stop()
        self._stop_watcher()

    def _ensure_watcher(self) -> None:
        if not self._watch_enabled or self._watch_mode != "poll":
            return
        if self._watch_thread and self._watch_thread.is_alive():
            return
        self._watch_stop_event.clear()
        self._watch_thread = threading.Thread(
            target=self._watch_loop,
            daemon=True,
            name=f"schedule.Watcher[{id(self)}]",
        )
        self._watch_thread.start()

    def _stop_watcher(self) -> None:
        self._watch_stop_event.set()
        thread = self._watch_thread
        if thread and thread.is_alive():
            thread.join()
        self._watch_thread = None

    def _watch_loop(self) -> None:
        while not self._watch_stop_event.is_set():
            self._sync_with_disk()
            if self._watch_stop_event.wait(self._watch_interval):
                break

    def run(self, block: bool = True) -> Optional[threading.Thread]:
        if block:
            self._stop_event.clear()
            try:
                while not self._stop_event.is_set():
                    self.run_pending()
                    if self._stop_event.wait(self._run_interval):
                        break
            except KeyboardInterrupt:
                logger.info("Scheduler stopped")
            finally:
                self._stop_event.set()
            return None

        return self.start()

    def __del__(self) -> None:  # pragma: no cover - best effort
        try:
            self.shutdown()
        except Exception:
            pass

    def get_next_run(
        self, tag: Optional[Hashable] = None
    ) -> Optional[datetime.datetime]:
        """
        Datetime when the next job should run.

        :param tag: Filter the next run for the given tag parameter

        :return: A :class:`~datetime.datetime` object
                 or None if no jobs scheduled
        """
        if not self.jobs:
            return None
        jobs_filtered = self.get_jobs(tag)
        if not jobs_filtered:
            return None
        return min(jobs_filtered).next_run

    next_run = property(get_next_run)

    @property
    def idle_seconds(self) -> Optional[float]:
        """
        :return: Number of seconds until
                 :meth:`next_run <Scheduler.next_run>`
                 or None if no jobs are scheduled
        """
        if not self.next_run:
            return None
        return (self.next_run - datetime.datetime.now()).total_seconds()


class Job:
    """
    A periodic job as used by :class:`Scheduler`.

    :param interval: A quantity of a certain time unit
    :param scheduler: The :class:`Scheduler <Scheduler>` instance that
                      this job will register itself with once it has
                      been fully configured in :meth:`Job.do()`.

    Every job runs at a given fixed time interval that is defined by:

    * a :meth:`time unit <Job.second>`
    * a quantity of `time units` defined by `interval`

    A job is usually created and returned by :meth:`Scheduler.every`
    method, which also defines its `interval`.
    """

    def __init__(self, interval: int, scheduler: Optional[Scheduler] = None):
        self.interval: int = interval  # pause interval * unit between runs
        self.latest: Optional[int] = None  # upper limit to the interval
        self.job_func: Optional[functools.partial] = None  # the job job_func to run

        # time units, e.g. 'minutes', 'hours', ...
        self.unit: Optional[str] = None

        # optional time at which this job runs
        self.at_time: Optional[datetime.time] = None

        # optional time zone of the self.at_time field. Only relevant when at_time is not None
        self.at_time_zone = None

        # datetime of the last run
        self.last_run: Optional[datetime.datetime] = None

        # datetime of the next run
        self.next_run: Optional[datetime.datetime] = None

        # Weekday to run the job at. Only relevant when unit is 'weeks'.
        # For example, when asking 'every week on tuesday' the start_day is 'tuesday'.
        self.start_day: Optional[str] = None

        # optional time of final run
        self.cancel_after: Optional[datetime.datetime] = None

        self.tags: Set[Hashable] = set()  # unique set of tags for the job
        self.scheduler: Optional[Scheduler] = scheduler  # scheduler to register with

        # Persistence-related attributes (no-ops when persistence disabled)
        self.job_id: Optional[str] = None
        self.run_once: bool = False
        self._persist_args: List[Any] = []
        self._persist_kwargs: Dict[str, Any] = {}
        self._callable_path: Optional[str] = None
        self._stdout: Optional[TextIO] = None
        self._stderr: Optional[TextIO] = None

    def __lt__(self, other) -> bool:
        """
        PeriodicJobs are sortable based on the scheduled time they
        run next.
        """
        return self.next_run < other.next_run

    def __str__(self) -> str:
        if hasattr(self.job_func, "__name__"):
            job_func_name = self.job_func.__name__  # type: ignore
        else:
            job_func_name = repr(self.job_func)

        return ("Job(interval={}, unit={}, do={}, args={}, kwargs={})").format(
            self.interval,
            self.unit,
            job_func_name,
            "()" if self.job_func is None else self.job_func.args,
            "{}" if self.job_func is None else self.job_func.keywords,
        )

    def __repr__(self):
        def format_time(t):
            return t.strftime("%Y-%m-%d %H:%M:%S") if t else "[never]"

        def is_repr(j):
            return not isinstance(j, Job)

        timestats = "(last run: %s, next run: %s)" % (
            format_time(self.last_run),
            format_time(self.next_run),
        )

        if hasattr(self.job_func, "__name__"):
            job_func_name = self.job_func.__name__
        else:
            job_func_name = repr(self.job_func)

        if self.job_func is not None:
            args = [repr(x) if is_repr(x) else str(x) for x in self.job_func.args]
            kwargs = ["%s=%s" % (k, repr(v)) for k, v in self.job_func.keywords.items()]
            call_repr = job_func_name + "(" + ", ".join(args + kwargs) + ")"
        else:
            call_repr = "[None]"

        if self.at_time is not None:
            return "Every %s %s at %s do %s %s" % (
                self.interval,
                self.unit[:-1] if self.interval == 1 else self.unit,
                self.at_time,
                call_repr,
                timestats,
            )
        else:
            fmt = (
                "Every %(interval)s "
                + ("to %(latest)s " if self.latest is not None else "")
                + "%(unit)s do %(call_repr)s %(timestats)s"
            )

            return fmt % dict(
                interval=self.interval,
                latest=self.latest,
                unit=(self.unit[:-1] if self.interval == 1 else self.unit),
                call_repr=call_repr,
                timestats=timestats,
            )

    @property
    def second(self):
        if self.interval != 1:
            raise IntervalError("Use seconds instead of second")
        return self.seconds

    @property
    def seconds(self):
        self.unit = "seconds"
        return self

    @property
    def minute(self):
        if self.interval != 1:
            raise IntervalError("Use minutes instead of minute")
        return self.minutes

    @property
    def minutes(self):
        self.unit = "minutes"
        return self

    @property
    def hour(self):
        if self.interval != 1:
            raise IntervalError("Use hours instead of hour")
        return self.hours

    @property
    def hours(self):
        self.unit = "hours"
        return self

    @property
    def day(self):
        if self.interval != 1:
            raise IntervalError("Use days instead of day")
        return self.days

    @property
    def days(self):
        self.unit = "days"
        return self

    @property
    def week(self):
        if self.interval != 1:
            raise IntervalError("Use weeks instead of week")
        return self.weeks

    @property
    def weeks(self):
        self.unit = "weeks"
        return self

    @property
    def monday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .monday() jobs is only allowed for weekly jobs. "
                "Using .monday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "monday"
        return self.weeks

    @property
    def tuesday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .tuesday() jobs is only allowed for weekly jobs. "
                "Using .tuesday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "tuesday"
        return self.weeks

    @property
    def wednesday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .wednesday() jobs is only allowed for weekly jobs. "
                "Using .wednesday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "wednesday"
        return self.weeks

    @property
    def thursday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .thursday() jobs is only allowed for weekly jobs. "
                "Using .thursday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "thursday"
        return self.weeks

    @property
    def friday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .friday() jobs is only allowed for weekly jobs. "
                "Using .friday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "friday"
        return self.weeks

    @property
    def saturday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .saturday() jobs is only allowed for weekly jobs. "
                "Using .saturday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "saturday"
        return self.weeks

    @property
    def sunday(self):
        if self.interval != 1:
            raise IntervalError(
                "Scheduling .sunday() jobs is only allowed for weekly jobs. "
                "Using .sunday() on a job scheduled to run every 2 or more weeks "
                "is not supported."
            )
        self.start_day = "sunday"
        return self.weeks

    def tag(self, *tags: Hashable):
        """
        Tags the job with one or more unique identifiers.

        Tags must be hashable. Duplicate tags are discarded.

        :param tags: A unique list of ``Hashable`` tags.
        :return: The invoked job instance
        """
        if not all(isinstance(tag, Hashable) for tag in tags):
            raise TypeError("Tags must be hashable")
        self.tags.update(tags)
        scheduler = self.scheduler
        if scheduler is not None and scheduler.persistence_enabled:
            scheduler._persist_tags(self.job_id, self.tags)
        return self

    def stdout(self, stream: Optional[TextIO]) -> "Job":
        """Redirect stdout to ``stream`` while this job runs (None resets)."""
        if stream is not None and not hasattr(stream, "write"):
            raise TypeError("stdout target must implement write()")
        self._stdout = stream
        return self

    def stderr(self, stream: Optional[TextIO]) -> "Job":
        """Redirect stderr to ``stream`` while this job runs (None resets)."""
        if stream is not None and not hasattr(stream, "write"):
            raise TypeError("stderr target must implement write()")
        self._stderr = stream
        return self

    def sys(
        self,
        stdout: Optional[TextIO] = None,
        stderr: Optional[TextIO] = None,
    ) -> "Job":
        """Convenience to set stdout and stderr in one call."""
        if stdout is not None:
            self.stdout(stdout)
        if stderr is not None:
            self.stderr(stderr)
        return self

    def delete(self) -> None:
        """Unschedule this job and remove any persisted metadata."""
        scheduler = self.scheduler
        if scheduler is None:
            return
        job_id = getattr(self, "job_id", None)
        scheduler.cancel_job(self)
        if scheduler.persistence_enabled:
            scheduler._forget_job(job_id, remove_persist=True)

    def at(self, time_str: str, tz: Optional[str] = None):
        """
        Specify a particular time that the job should be run at.

        :param time_str: A string in one of the following formats:

            - For daily jobs -> `HH:MM:SS` or `HH:MM`
            - For hourly jobs -> `MM:SS` or `:MM`
            - For minute jobs -> `:SS`

            The format must make sense given how often the job is
            repeating; for example, a job that repeats every minute
            should not be given a string in the form `HH:MM:SS`. The
            difference between `:MM` and `:SS` is inferred from the
            selected time-unit (e.g. `every().hour.at(':30')` vs.
            `every().minute.at(':30')`).

        :param tz: The timezone that this timestamp refers to. Can be
            a string that can be parsed by pytz.timezone(), or a pytz.BaseTzInfo object

        :return: The invoked job instance
        """
        if self.unit not in ("days", "hours", "minutes") and not self.start_day:
            raise ScheduleValueError(
                "Invalid unit (valid units are `days`, `hours`, and `minutes`)"
            )

        if tz is not None:
            import pytz

            if isinstance(tz, str):
                self.at_time_zone = pytz.timezone(tz)  # type: ignore
            elif isinstance(tz, pytz.BaseTzInfo):
                self.at_time_zone = tz
            else:
                raise ScheduleValueError(
                    "Timezone must be string or pytz.timezone object"
                )

        if not isinstance(time_str, str):
            raise TypeError("at() should be passed a string")
        if self.unit == "days" or self.start_day:
            if not re.match(r"^[0-2]\d:[0-5]\d(:[0-5]\d)?$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for a daily job (valid format is HH:MM(:SS)?)"
                )
        if self.unit == "hours":
            if not re.match(r"^([0-5]\d)?:[0-5]\d$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for an hourly job (valid format is (MM)?:SS)"
                )

        if self.unit == "minutes":
            if not re.match(r"^:[0-5]\d$", time_str):
                raise ScheduleValueError(
                    "Invalid time format for a minutely job (valid format is :SS)"
                )
        time_values = time_str.split(":")
        hour: Union[str, int]
        minute: Union[str, int]
        second: Union[str, int]
        if len(time_values) == 3:
            hour, minute, second = time_values
        elif len(time_values) == 2 and self.unit == "minutes":
            hour = 0
            minute = 0
            _, second = time_values
        elif len(time_values) == 2 and self.unit == "hours" and len(time_values[0]):
            hour = 0
            minute, second = time_values
        else:
            hour, minute = time_values
            second = 0
        if self.unit == "days" or self.start_day:
            hour = int(hour)
            if not (0 <= hour <= 23):
                raise ScheduleValueError(
                    "Invalid number of hours ({} is not between 0 and 23)"
                )
        elif self.unit == "hours":
            hour = 0
        elif self.unit == "minutes":
            hour = 0
            minute = 0
        hour = int(hour)
        minute = int(minute)
        second = int(second)
        self.at_time = datetime.time(hour, minute, second)
        return self

    def to(self, latest: int):
        """
        Schedule the job to run at an irregular (randomized) interval.

        The job's interval will randomly vary from the value given
        to  `every` to `latest`. The range defined is inclusive on
        both ends. For example, `every(A).to(B).seconds` executes
        the job function every N seconds such that A <= N <= B.

        :param latest: Maximum interval between randomized job runs
        :return: The invoked job instance
        """
        self.latest = latest
        return self

    def until(
        self,
        until_time: Union[datetime.datetime, datetime.timedelta, datetime.time, str],
    ):
        """
        Schedule job to run until the specified moment.

        The job is canceled whenever the next run is calculated and it turns out the
        next run is after the until_time. The job is also canceled right before it runs,
        if the current time is after until_time. This latter case can happen when the
        the job was scheduled to run before until_time, but runs after until_time.

        If until_time is a moment in the past, ScheduleValueError is thrown.

        :param until_time: A moment in the future representing the latest time a job can
           be run. If only a time is supplied, the date is set to today.
           The following formats are accepted:

           - datetime.datetime
           - datetime.timedelta
           - datetime.time
           - String in one of the following formats: "%Y-%m-%d %H:%M:%S",
             "%Y-%m-%d %H:%M", "%Y-%m-%d", "%H:%M:%S", "%H:%M"
             as defined by strptime() behaviour. If an invalid string format is passed,
             ScheduleValueError is thrown.

        :return: The invoked job instance
        """

        if isinstance(until_time, datetime.datetime):
            self.cancel_after = until_time
        elif isinstance(until_time, datetime.timedelta):
            self.cancel_after = datetime.datetime.now() + until_time
        elif isinstance(until_time, datetime.time):
            self.cancel_after = datetime.datetime.combine(
                datetime.datetime.now(), until_time
            )
        elif isinstance(until_time, str):
            cancel_after = self._decode_datetimestr(
                until_time,
                [
                    "%Y-%m-%d %H:%M:%S",
                    "%Y-%m-%d %H:%M",
                    "%Y-%m-%d",
                    "%H:%M:%S",
                    "%H:%M",
                ],
            )
            if cancel_after is None:
                raise ScheduleValueError("Invalid string format for until()")
            if "-" not in until_time:
                # the until_time is a time-only format. Set the date to today
                now = datetime.datetime.now()
                cancel_after = cancel_after.replace(
                    year=now.year, month=now.month, day=now.day
                )
            self.cancel_after = cancel_after
        else:
            raise TypeError(
                "until() takes a string, datetime.datetime, datetime.timedelta, "
                "datetime.time parameter"
            )
        if self.cancel_after < datetime.datetime.now():
            raise ScheduleValueError(
                "Cannot schedule a job to run until a time in the past"
            )
        return self

    def do(self, job_func: Callable, *args, **kwargs):
        """
        Specifies the job_func that should be called every time the
        job runs.

        Any additional arguments are passed on to job_func when
        the job runs.

        :param job_func: The function to be scheduled
        :return: The invoked job instance
        """

        scheduler = self.scheduler

        run_once = bool(kwargs.pop("run_once", False))
        provided_id = kwargs.pop("id", None)
        id_fn = kwargs.pop("id_fn", None)
        call_kwargs = kwargs.copy()

        if scheduler is not None and scheduler.persistence_enabled:
            job_id = scheduler._resolve_job_id(provided_id, id_fn)
            existing = scheduler._get_job_by_id(job_id)
            if existing is not None:
                persistence_logger.info("Job '%s' already exists, skipping", job_id)
                return existing

            self.job_id = job_id
            self._callable_path = get_full_callable_path(job_func)
            self._persist_args = list(args)
            self._persist_kwargs = call_kwargs.copy()
        else:
            if isinstance(provided_id, str) and provided_id:
                self.job_id = provided_id
            elif callable(id_fn):
                resolved = id_fn()
                self.job_id = resolved if isinstance(resolved, str) and resolved else None
            else:
                self.job_id = None

        self.run_once = run_once

        self.job_func = functools.partial(job_func, *args, **call_kwargs)
        functools.update_wrapper(self.job_func, job_func)
        self._schedule_next_run()
        if scheduler is None:
            raise ScheduleError(
                "Unable to a add job to schedule. "
                "Job is not associated with an scheduler"
            )

        scheduler.jobs.append(self)

        if scheduler.persistence_enabled:
            scheduler._register_persistent_job(self)

        return self

    @property
    def should_run(self) -> bool:
        """
        :return: ``True`` if the job should be run now.
        """
        assert self.next_run is not None, "must run _schedule_next_run before"
        return datetime.datetime.now() >= self.next_run

    def run(self):
        """
        Run the job and immediately reschedule it.
        If the job's deadline is reached (configured using .until()), the job is not
        run and CancelJob is returned immediately. If the next scheduled run exceeds
        the job's deadline, CancelJob is returned after the execution. In this latter
        case CancelJob takes priority over any other returned value.

        :return: The return value returned by the `job_func`, or CancelJob if the job's
                 deadline is reached.

        """
        if self._is_overdue(datetime.datetime.now()):
            logger.debug("Cancelling job %s", self)
            return CancelJob

        logger.debug("Running job %s", self)
        with contextlib.ExitStack() as stack:
            if self._stdout is not None:
                stack.enter_context(contextlib.redirect_stdout(self._stdout))
            if self._stderr is not None:
                stack.enter_context(contextlib.redirect_stderr(self._stderr))
            ret = self.job_func()
        self.last_run = datetime.datetime.now()
        self._schedule_next_run()

        if self._is_overdue(self.next_run):
            logger.debug("Cancelling job %s", self)
            return CancelJob
        if self.run_once:
            logger.debug("Completing run-once job %s", self)
            return CancelJob
        return ret

    def _schedule_next_run(self) -> None:
        """
        Compute the instant when this job should run next.
        """
        if self.unit not in ("seconds", "minutes", "hours", "days", "weeks"):
            raise ScheduleValueError(
                "Invalid unit (valid units are `seconds`, `minutes`, `hours`, "
                "`days`, and `weeks`)"
            )
        if self.latest is not None:
            if not (self.latest >= self.interval):
                raise ScheduleError("`latest` is greater than `interval`")
            interval = random.randint(self.interval, self.latest)
        else:
            interval = self.interval

        # Do all computation in the context of the requested timezone
        now = datetime.datetime.now(self.at_time_zone)

        next_run = now

        if self.start_day is not None:
            if self.unit != "weeks":
                raise ScheduleValueError("`unit` should be 'weeks'")
            next_run = _move_to_next_weekday(next_run, self.start_day)

        if self.at_time is not None:
            next_run = self._move_to_at_time(next_run)

        period = datetime.timedelta(**{self.unit: interval})
        if interval != 1:
            next_run += period

        while next_run <= now:
            next_run += period

        next_run = self._correct_utc_offset(
            next_run, fixate_time=(self.at_time is not None)
        )

        # To keep the api consistent with older versions, we have to set the 'next_run' to a naive timestamp in the local timezone.
        # Because we want to stay backwards compatible with older versions.
        if self.at_time_zone is not None:
            # Convert back to the local timezone
            next_run = next_run.astimezone()

            next_run = next_run.replace(tzinfo=None)

        self.next_run = next_run

    def _move_to_at_time(self, moment: datetime.datetime) -> datetime.datetime:
        """
        Takes a datetime and moves the time-component to the job's at_time.
        """
        if self.at_time is None:
            return moment

        kwargs = {"second": self.at_time.second, "microsecond": 0}

        if self.unit == "days" or self.start_day is not None:
            kwargs["hour"] = self.at_time.hour

        if self.unit in ["days", "hours"] or self.start_day is not None:
            kwargs["minute"] = self.at_time.minute

        moment = moment.replace(**kwargs)  # type: ignore

        # When we set the time elements, we might end up in a different UTC-offset than the current offset.
        # This happens when we cross into or out of daylight saving time.
        moment = self._correct_utc_offset(moment, fixate_time=True)

        return moment

    def _correct_utc_offset(
        self, moment: datetime.datetime, fixate_time: bool
    ) -> datetime.datetime:
        """
        Given a datetime, corrects any mistakes in the utc offset.
        This is similar to pytz' normalize, but adds the ability to attempt
        keeping the time-component at the same hour/minute/second.
        """
        if self.at_time_zone is None:
            return moment
        # Normalize corrects the utc-offset to match the timezone
        # For example: When a date&time&offset does not exist within a timezone,
        # the normalization will change the utc-offset to where it is valid.
        # It does this while keeping the moment in time the same, by moving the
        # time component opposite of the utc-change.
        offset_before_normalize = moment.utcoffset()
        moment = self.at_time_zone.normalize(moment)
        offset_after_normalize = moment.utcoffset()

        if offset_before_normalize == offset_after_normalize:
            # There was no change in the utc-offset, datetime didn't change.
            return moment

        # The utc-offset and time-component has changed

        if not fixate_time:
            # No need to fixate the time.
            return moment

        offset_diff = offset_after_normalize - offset_before_normalize

        # Adjust the time to reset the date-time to have the same HH:mm components
        moment -= offset_diff

        # Check if moving the timestamp back by the utc-offset-difference made it end up
        # in a moment that does not exist within the current timezone/utc-offset
        re_normalized_offset = self.at_time_zone.normalize(moment).utcoffset()
        if re_normalized_offset != offset_after_normalize:
            # We ended up in a DST Gap. The requested 'at' time does not exist
            # within the current timezone/utc-offset. As a best effort, we will
            # schedule the job 1 offset later than possible.
            # For example, if 02:23 does not exist (because DST moves from 02:00
            # to 03:00), this will schedule the job at 03:23.
            moment += offset_diff
        return moment

    def _is_overdue(self, when: datetime.datetime):
        return self.cancel_after is not None and when > self.cancel_after

    def _decode_datetimestr(
        self, datetime_str: str, formats: List[str]
    ) -> Optional[datetime.datetime]:
        for f in formats:
            try:
                return datetime.datetime.strptime(datetime_str, f)
            except ValueError:
                pass
        return None




# The following methods are shortcuts for not having to
# create a Scheduler instance:

#: Default :class:`Scheduler <Scheduler>` object
default_scheduler = Scheduler()

#: Default :class:`Jobs <Job>` list
jobs = default_scheduler.jobs  # todo: should this be a copy, e.g. jobs()?


def every(interval: int = 1) -> Job:
    """Calls :meth:`every <Scheduler.every>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.every(interval)


def run_pending() -> None:
    """Calls :meth:`run_pending <Scheduler.run_pending>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.run_pending()


def run_all(delay_seconds: int = 0) -> None:
    """Calls :meth:`run_all <Scheduler.run_all>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.run_all(delay_seconds=delay_seconds)


def get_jobs(tag: Optional[Hashable] = None) -> List[Job]:
    """Calls :meth:`get_jobs <Scheduler.get_jobs>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.get_jobs(tag)


def clear(tag: Optional[Hashable] = None, persist: bool = False) -> None:
    """Calls :meth:`clear <Scheduler.clear>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.clear(tag, persist=persist)


def cancel_job(job: Job) -> None:
    """Calls :meth:`cancel_job <Scheduler.cancel_job>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    default_scheduler.cancel_job(job)


def start(interval: Optional[float] = None) -> Optional[threading.Thread]:
    """Start the default scheduler in the background."""
    if interval is not None:
        default_scheduler.set_interval(interval)
    return default_scheduler.start()


def stop() -> None:
    """Stop the default scheduler background thread if running."""
    default_scheduler.stop()


def is_running() -> bool:
    """Return whether the default scheduler background thread is active."""
    return default_scheduler.is_running()


def shutdown() -> None:
    """Stop the default scheduler and watcher threads."""
    default_scheduler.shutdown()


def enable_persistence(store: str = ".jobs", restore: bool = True) -> None:
    """Enable filesystem persistence on the default scheduler."""
    default_scheduler.enable_persistence(store, restore=restore)


def persistence_enabled() -> bool:
    """Return whether persistence is currently enabled."""
    return default_scheduler.persistence_enabled


def restore_jobs() -> None:
    """Restore persisted jobs into the default scheduler."""
    default_scheduler.restore_jobs()


def register_func(func: Callable) -> Callable:
    """Register a callable for later restoration by dotted path."""
    return default_scheduler.register_func(func)


def save_job(
    job_id: str,
    interval: Union[int, float],
    unit: str,
    func_name: str,
    args: Optional[List[Any]] = None,
    kwargs: Optional[Dict[str, Any]] = None,
    run_once: bool = False,
    tags: Optional[Iterable[Hashable]] = None,
) -> str:
    """Persist job metadata to disk using the default scheduler."""
    return default_scheduler.save_job(
        job_id,
        interval,
        unit,
        func_name,
        args=args,
        kwargs=kwargs,
        run_once=run_once,
        tags=tags,
    )


def load_jobs_on_disk() -> List[Dict[str, Any]]:
    """Load raw persisted job metadata from disk."""
    return default_scheduler.load_jobs_on_disk()


def job_path(job_id: str) -> str:
    """Return the filesystem path for the given persisted job id."""
    return default_scheduler.job_path(job_id)


def next_run(tag: Optional[Hashable] = None) -> Optional[datetime.datetime]:
    """Calls :meth:`next_run <Scheduler.next_run>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.get_next_run(tag)


def idle_seconds() -> Optional[float]:
    """Calls :meth:`idle_seconds <Scheduler.idle_seconds>` on the
    :data:`default scheduler instance <default_scheduler>`.
    """
    return default_scheduler.idle_seconds


def repeat(job, *args, **kwargs):
    """
    Decorator to schedule a new periodic job.

    Any additional arguments are passed on to the decorated function
    when the job runs.

    :param job: a :class:`Jobs <Job>`
    """

    def _schedule_decorator(decorated_function):
        job.do(decorated_function, *args, **kwargs)
        return decorated_function

    return _schedule_decorator


def _move_to_next_weekday(moment: datetime.datetime, weekday: str):
    """
    Move the given timestamp to the nearest given weekday. May be this week
    or next week. If the timestamp is already at the given weekday, it is not
    moved.
    """
    weekday_index = _weekday_index(weekday)

    days_ahead = weekday_index - moment.weekday()
    if days_ahead < 0:
        # Target day already happened this week, move to next week
        days_ahead += 7
    return moment + datetime.timedelta(days=days_ahead)


def _weekday_index(day: str) -> int:
    weekdays = (
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    )
    if day not in weekdays:
        raise ScheduleValueError(
            "Invalid start day (valid start days are {})".format(weekdays)
        )
    return weekdays.index(day)
