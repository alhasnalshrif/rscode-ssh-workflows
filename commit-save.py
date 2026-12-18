"""Runs over the authenticated SSH exec channel. Commits a staged SFTP upload."""
import hashlib
import os
import stat
import sys

def signature(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)

def sha256(fd):
    digest = hashlib.sha256()
    while True:
        chunk = os.read(fd, 1024 * 1024)
        if not chunk:
            return digest.hexdigest()
        digest.update(chunk)

def copy_attributes(source, staged):
    if sys.platform == 'darwin':
        import ctypes
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.fcopyfile(source, staged, None, (1 << 0) | (1 << 2)):
            raise OSError(ctypes.get_errno(), 'Cannot copy ACL or extended attributes')
    elif sys.platform.startswith('linux'):
        names = set(os.listxattr(source))
        for name in set(os.listxattr(staged)) - names:
            os.removexattr(staged, name)
        for name in sorted(names):
            value = os.getxattr(source, name)
            if name not in os.listxattr(staged) or os.getxattr(staged, name) != value:
                os.setxattr(staged, name, value)
        if set(os.listxattr(staged)) != names or any(
            os.getxattr(source, name) != os.getxattr(staged, name) for name in names
        ):
            raise RuntimeError('Extended attributes differ after copying')
    else:
        raise RuntimeError('Metadata-preserving replacement is unsupported on this host')

def commit(source_path, staged_path, expected, uploaded):
    if expected == '-':
        staged = os.open(staged_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(staged)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or sha256(staged) != uploaded:
                raise RuntimeError('Incomplete or invalid upload')
            os.fsync(staged)
            if signature(os.lstat(staged_path)) != signature(info):
                raise RuntimeError('Temporary file changed during save')
            os.link(staged_path, source_path, follow_symlinks=False)
            os.unlink(staged_path)
        finally:
            os.close(staged)
        return
    source = os.open(source_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        staged = os.open(staged_path, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(source)
            stage_info = os.fstat(staged)
            if not stat.S_ISREG(info.st_mode) or not stat.S_ISREG(stage_info.st_mode):
                raise RuntimeError('Only regular files can be replaced')
            if info.st_nlink != 1 or stage_info.st_nlink != 1:
                raise RuntimeError('Replacing a hard-linked file would split its links')
            if getattr(info, 'st_flags', 0) or info.st_mode & 0o7000:
                raise RuntimeError('File flags or special permission bits require manual editing')
            if sha256(source) != expected:
                raise RuntimeError('Remote file changed during save. Compare with the server.')
            if sha256(staged) != uploaded:
                raise RuntimeError('Incomplete upload. Original file retained.')
            if (info.st_uid, info.st_gid) != (stage_info.st_uid, stage_info.st_gid):
                raise RuntimeError('Atomic replacement would change the file owner or group')
            os.fchmod(staged, stat.S_IMODE(info.st_mode))
            copy_attributes(source, staged)
            if stat.S_IMODE(os.fstat(staged).st_mode) != stat.S_IMODE(info.st_mode):
                raise RuntimeError('Copied ACL changed the file mode')
            os.fsync(staged)
            if signature(os.lstat(source_path)) != signature(info):
                raise RuntimeError('Remote file changed during save. Compare with the server.')
            if signature(os.lstat(staged_path)) != signature(os.fstat(staged)):
                raise RuntimeError('Temporary file changed during save')
            os.replace(staged_path, source_path)
        finally:
            os.close(staged)
    finally:
        os.close(source)

try:
    commit(*sys.argv[1:])
except (OSError, RuntimeError) as error:
    sys.exit(str(error))
