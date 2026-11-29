"""Identity of one known workbench child; no scheduling or run records.

Notebook, data readers and development agents retain their own lifecycles.
An identity is evidence to recheck, not permission to signal a process.
"""


import os


def _read(path, maximum=65536):
    with open(path, "rb") as stream:
        raw = stream.read(maximum + 1)
    if len(raw) > maximum:
        raise RuntimeError("Process observation byte budget exceeded")
    return raw


def descendants(owner, *, include_owner=False):
    """Sample a supervisor process tree under `/proc` with bounded memory/thread traversal."""
    pending, seen, result = [int(owner)], set(), {}
    page_size = os.sysconf("SC_PAGE_SIZE")
    while pending:
        pid = pending.pop()
        if pid in seen:
            continue
        if len(seen) >= 256:
            raise RuntimeError("Development process count budget exceeded")
        seen.add(pid)
        try:
            fields = _read(f"/proc/{pid}/stat", 32768).decode().rsplit(")", 1)[1].split()
            if include_owner or pid != owner:
                result[pid] = dict(
                    start=fields[19],
                    state=fields[0],
                    cpu_ticks=int(fields[11]) + int(fields[12]),
                    rss_bytes=int(fields[21]) * page_size,
                )
            with os.scandir(f"/proc/{pid}/task") as tasks:
                for count, task in enumerate(tasks):
                    if count >= 4096:
                        break
                    try:
                        children = _read(task.path + "/children", 65536).split()
                    except OSError:
                        continue
                    for child in children:
                        if len(pending) < 512:
                            pending.append(int(child))
        except (OSError, IndexError, ValueError, UnicodeError):
            continue
    return result


def process_identity(pid):
    """Return the original pid/start/boot shape, or None for an absent process."""
    if type(pid) is not int or not 1 <= pid < 2**31:
        return None
    try:
        fields = _read(f"/proc/{pid}/stat", 32768).decode().rsplit(")", 1)[1].split()
        if fields[0] == "Z":
            return None
        return dict(pid=pid, start=fields[19],
                    boot=_read("/proc/sys/kernel/random/boot_id", 128).decode().strip())
    except (OSError, IndexError, UnicodeError):
        return None
