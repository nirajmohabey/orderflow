"""Owner-only local state. Restrict empty files before writing any content."""
import os
from pathlib import Path
import stat


def _windows_private(path, directory):
    import ctypes as c
    from ctypes import wintypes as w

    api = c.WinDLL("advapi32", use_last_error=True)
    local_free = c.WinDLL("kernel32", use_last_error=True).LocalFree
    owner, descriptor, acl, sid = (c.c_void_p() for _ in range(4))
    pointer = c.byref
    name = c.c_wchar_p(str(path.absolute()))
    # OWNER_SECURITY_INFORMATION, SE_FILE_OBJECT
    error = api.GetNamedSecurityInfoW(name, 1, 1, pointer(owner), None, None, None, pointer(descriptor))
    if error:
        raise c.WinError(error)
    try:
        # GetCurrentProcessToken pseudo-handle and TokenUser.
        size = w.DWORD()
        token = w.HANDLE(-4)
        api.GetTokenInformation(token, 1, None, 0, pointer(size))
        user = c.create_string_buffer(size.value)
        if not api.GetTokenInformation(token, 1, user, size, pointer(size)):
            raise c.WinError(c.get_last_error())
        if not api.EqualSid(owner, c.c_void_p.from_buffer(user)):
            raise PermissionError("Unexpected owner of private state")
        if not api.ConvertSidToStringSidW(owner, pointer(sid)):
            raise c.WinError(c.get_last_error())
        flags = "OICI" if directory else ""
        sddl = c.c_wchar_p("D:P(A;" + flags + ";FA;;;" + c.wstring_at(sid) + ")")
        if not api.ConvertStringSecurityDescriptorToSecurityDescriptorW(sddl, 1, pointer(acl), None):
            raise c.WinError(c.get_last_error())
        if not api.SetFileSecurityW(name, w.DWORD(0x80000004), acl):
            raise c.WinError(c.get_last_error())
    finally:
        for value in (sid, acl, descriptor):
            if value:
                local_free(value)


def protect(path, *, directory=False, container_owner=False):
    path = Path(path)
    info = path.lstat()
    if (getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT or
            not (stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode))):
        raise PermissionError("Unexpected private state type")
    if os.name == "nt":
        _windows_private(path, directory)
    else:
        if info.st_uid != os.geteuid() and not (container_owner and os.geteuid() == 0 and info.st_uid == 10001):
            raise PermissionError("Unexpected owner of private state")
        path.chmod(0o700 if directory else 0o600)
    return path


def private_dir(path, *, container_owner=False):
    path = Path(path)
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    return protect(path, directory=True, container_owner=container_owner)


def private_open(path, mode="xb"):
    if mode not in {"xb", "ab", "wb"}:
        raise ValueError("Expected a private binary write")
    path = Path(path)
    if path.exists() and mode != "xb":
        protect(path)
    file = open(
        path, mode, opener=lambda name, flags: os.open(name, flags | getattr(os, "O_NOFOLLOW", 0), 0o600))
    try:
        protect(path)
        return file
    except BaseException:
        file.close()
        raise


def write_private(path, value):
    with private_open(path) as file:
        file.write(value.encode("utf-8") if isinstance(value, str) else value)
