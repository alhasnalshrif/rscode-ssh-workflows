# SSH Workflows for RSCode

SSH Workflows lets you browse and edit a remote folder in RSCode over SFTP, and open an SSH terminal in the same project. Version 0.3.0 is an experimental release.

## Install

Install [SSH Workflows from Open VSX](https://open-vsx.org/extension/alhasnalshrif/ssh-workflows), or search for `alhasnalshrif.ssh-workflows` in RSCode’s Extensions view. Then click **SSH** in the status bar and choose **Connect to host**.

You can also download the VSIX from [GitHub Releases](https://github.com/alhasnalshrif/rscode-ssh-workflows/releases) and run **Extensions: Install from VSIX…** from the command palette.

## Usage

Use the SSH status bar, or **Open Remote Folder** (macOS: Cmd+Option+O). Open folders from Explorer, revisit saved projects and favorites, and use the Explorer context menu to open an SSH terminal in the selected directory. The native Open Folder dialog opens local paths.

Use the `sshWorkflows.hostOverrides` user setting to configure a host. For example, `{"staging":{"readOnly":true,"autoTerminal":false}}` blocks Explorer writes. SSH terminals keep the permissions of the SSH account. Password and key passphrase prompts do not store credentials.

Saves stage the upload in the same directory, confirm its hash, and atomically replace an existing regular file via a helper on the authenticated SSH connection. The server must have Python 3 and allow SSH exec. Linux uses filesystem xattrs, including POSIX ACLs exposed as xattrs. macOS uses copyfile for ACLs and xattrs. Unsupported metadata, hard links, symlinks and special mode bits can make a save fail without replacing the original. Newly created files use an exclusive final link, so an existing destination is preserved. Files opened or saved in the editor are capped at 16 MiB. Optional backups have private permissions and require manual retention.

If a save fails, the unsaved edit stays in RSCode. Use Reconnect and Retry. If the server changed the file, compare it with the editor or save a local copy. The original and staged content are checked before replacement, but programs writing outside the extension do not share a lock. A connection cut can leave a private temporary file, which the same window attempts to remove on the next save of that file.

The files and terminal may authenticate separately. ProxyJump chains and standard stdio ProxyCommand are supported. ProxyUseFdpass, specialized agent-based identity filtering and the full OpenSSH trust/certificate policy are not supported. Fingerprints are pinned separately from OpenSSH known_hosts.

## Development

Install Node.js, Python 3, and OpenSSH (including `sshd` and `ssh-keygen`) along with `nc`. Run `npm ci` and then `npm test`. Tests generate disposable SSH keys and start a loopback server on a free port. The server must be able to run as your test user. To build the VSIX, run `npx @vscode/vsce package`.

Report bugs in [GitHub Issues](https://github.com/alhasnalshrif/rscode-ssh-workflows/issues). Include your RSCode version, operating system and the steps to reproduce. Redact server addresses, credentials and private paths from logs.
