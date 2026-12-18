"""Run integration checks against a disposable SSH server on this machine."""
import getpass
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time


def run():
    sshd = shutil.which('sshd') or '/usr/sbin/sshd'
    if not Path(sshd).is_file():
        raise SystemExit('Install the OpenSSH server before running the tests.')
    with tempfile.TemporaryDirectory(prefix='ssh-workflows-') as location:
        fixture = Path(location)
        for key in ('host', 'client'):
            subprocess.run(['ssh-keygen', '-q', '-t', 'ed25519', '-N', '', '-f',
                            str(fixture / key)], check=True)
        keys = fixture / 'authorized_keys'
        keys.write_bytes((fixture / 'client.pub').read_bytes())
        keys.chmod(0o600)
        (fixture / 'project').mkdir()
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        config = fixture / 'sshd_config'
        config.write_text(f'''Port {port}
ListenAddress 127.0.0.1
HostKey "{fixture / 'host'}"
PidFile "{fixture / 'sshd.pid'}"
AuthorizedKeysFile "{keys}"
AllowUsers {getpass.getuser()}
StrictModes no
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
Subsystem sftp internal-sftp
''')
        with (fixture / 'sshd.log').open('w+') as log:
            process = subprocess.Popen([sshd, '-D', '-e', '-f', str(config)],
                                       stderr=log)
            try:
                for _ in range(50):
                    if process.poll() is not None:
                        break
                    try:
                        with socket.create_connection(('127.0.0.1', port), .1):
                            break
                    except OSError:
                        time.sleep(.1)
                else:
                    raise RuntimeError('Timed out starting the loopback SSH server')
                if process.poll() is not None:
                    log.seek(0)
                    raise RuntimeError(log.read())
                env = dict(os.environ, SSH_WORKFLOWS_TEST_DIR=location,
                           SSH_WORKFLOWS_TEST_PORT=str(port))
                for test in ('test-local.js', 'test-integration.js'):
                    subprocess.run(['node', str(Path(__file__).parent / test)], check=True, env=env, timeout=45)
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=5)


if __name__ == '__main__':
    run()
