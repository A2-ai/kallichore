//
// private_file.rs
//
// Licensed under the Elastic License 2.0. See LICENSE.txt for license information.
//

//! Creation of the files that hold a kernel's signing key, and of the
//! folder that holds sessions' channel sockets.

use std::fs::File;
use std::io;
use std::path::Path;
#[cfg(unix)]
use std::path::PathBuf;

/// Create a file for writing that only the user the server runs as can read.
///
/// A kernel's connection file and registration file hold the key the kernel's
/// messages are signed with. They are written to the temporary directory,
/// which on many systems every user can list and read from. `File::create`
/// leaves a new file's permissions to the process's umask, and leaves the
/// permissions of a file that is already there as they are.
///
/// On Unix, a file already at the path is removed and the new one is created
/// with mode 0600 in the call that creates it, so that there is no moment at
/// which others can read it. If something appears at the path in between, the
/// creation fails; the key is not written into a file somebody else made.
///
/// On other systems the file is created as `File::create` creates it.
pub fn create<P: AsRef<Path>>(path: P) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
    }

    #[cfg(not(unix))]
    {
        File::create(path)
    }
}

/// Open a private log, preserving its inode if it already exists. Unlike a
/// temporary key file, the path is supplied by the user and must never be
/// unlinked. Check the opened file before changing its mode or contents.
pub fn create_log(path: impl AsRef<Path>) -> io::Result<File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

        let file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let meta = file.metadata()?;
        if !meta.is_file() || meta.uid() != effective_uid() || meta.nlink() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "The log must be a regular file owned by this user with a single link",
            ));
        }
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        file.set_len(0)?;
        Ok(file)
    }

    #[cfg(not(unix))]
    {
        File::create(path)
    }
}

/// The user the server runs as.
#[cfg(unix)]
#[allow(unsafe_code)]
fn effective_uid() -> u32 {
    // SAFETY: geteuid has no preconditions and cannot fail.
    unsafe { libc::geteuid() }
}

/// A folder in `base` that only the user the server runs as can enter.
///
/// A session's channel socket lets whoever connects to it attach to the
/// session's kernel, so it goes in a folder others cannot reach. `base` is
/// used as it is when it already is such a folder (the XDG runtime directory,
/// or the per-user temporary directory on macOS). Otherwise (`/tmp`, or a
/// shared `--socket-dir`) the folder is `kallichore-<uid>` inside it, created
/// with mode 0700, or made 0700 if this user already owns it. A
/// `kallichore-<uid>` that is not a folder of this user's, a symbolic link
/// for one, is refused rather than used.
#[cfg(unix)]
pub fn private_directory(base: &Path) -> io::Result<PathBuf> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};

    let uid = effective_uid();
    let private =
        |meta: &std::fs::Metadata| meta.is_dir() && meta.uid() == uid && meta.mode() & 0o077 == 0;

    if private(&std::fs::metadata(base)?) {
        return Ok(base.to_path_buf());
    }

    let dir = base.join(format!("kallichore-{}", uid));
    match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(e),
    }
    let meta = std::fs::symlink_metadata(&dir)?;
    if !meta.is_dir() || meta.uid() != uid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} is not a folder of this user's", dir.display()),
        ));
    }
    if !private(&meta) {
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(dir)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::connection_file::ConnectionFile;
    use crate::registration_file::RegistrationFile;
    use kallichore_api::models::ConnectionInfo;
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;

    /// The permission bits of a file.
    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn logs_are_private_and_reopened_in_place() {
        use std::os::unix::fs::MetadataExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.log");
        let mut log = create_log(&path).unwrap();
        assert_eq!(mode(&path), 0o600);
        log.write_all(b"old log").unwrap();
        log.set_permissions(std::fs::Permissions::from_mode(0o644))
            .unwrap();
        let next = create_log(&path).unwrap();
        assert_eq!(
            next.metadata().unwrap().ino(),
            log.metadata().unwrap().ino()
        );
        assert_eq!(next.metadata().unwrap().len(), 0);
        assert_eq!(mode(&path), 0o600);
    }

    #[test]
    fn logs_refuse_links_and_devices_without_replacing_them() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("original");
        let link = dir.path().join("link");
        std::fs::write(&path, b"keep").unwrap();
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(create_log(&link).is_err());
        assert!(link.is_symlink());
        std::fs::hard_link(&path, dir.path().join("other")).unwrap();
        assert!(create_log(&path).is_err());
        assert_eq!(std::fs::read(path).unwrap(), b"keep");
        assert!(create_log("/dev/null").is_err());
    }

    #[test]
    fn a_private_folder_is_used_as_it_is() {
        let base = tempfile::tempdir().unwrap();
        std::fs::set_permissions(base.path(), std::fs::Permissions::from_mode(0o700)).unwrap();

        assert_eq!(private_directory(base.path()).unwrap(), base.path());
    }

    #[test]
    fn a_shared_folder_gets_a_private_one_inside() {
        let base = tempfile::tempdir().unwrap();
        std::fs::set_permissions(base.path(), std::fs::Permissions::from_mode(0o1777)).unwrap();

        let dir = private_directory(base.path()).unwrap();

        assert_eq!(dir.parent().unwrap(), base.path());
        assert_eq!(mode(&dir), 0o700);
        // Asked again, the same folder.
        assert_eq!(private_directory(base.path()).unwrap(), dir);
    }

    #[test]
    fn an_existing_folder_others_could_enter_is_closed() {
        let base = tempfile::tempdir().unwrap();
        std::fs::set_permissions(base.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let uid = effective_uid();
        let existing = base.path().join(format!("kallichore-{}", uid));
        std::fs::create_dir(&existing).unwrap();
        std::fs::set_permissions(&existing, std::fs::Permissions::from_mode(0o777)).unwrap();

        assert_eq!(private_directory(base.path()).unwrap(), existing);
        assert_eq!(mode(&existing), 0o700);
    }

    #[test]
    fn a_symbolic_link_in_place_of_the_folder_is_refused() {
        let base = tempfile::tempdir().unwrap();
        std::fs::set_permissions(base.path(), std::fs::Permissions::from_mode(0o1777)).unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let uid = effective_uid();
        std::os::unix::fs::symlink(
            elsewhere.path(),
            base.path().join(format!("kallichore-{}", uid)),
        )
        .unwrap();

        assert!(private_directory(base.path()).is_err());
    }

    #[test]
    fn a_new_file_is_readable_by_its_owner_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.json");

        create(&path).unwrap().write_all(b"new").unwrap();

        assert_eq!(mode(&path), 0o600);
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
    }

    #[test]
    fn a_file_others_could_read_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("key.json");
        std::fs::write(&path, b"old, and longer than the new contents").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();

        create(&path).unwrap().write_all(b"new").unwrap();

        assert_eq!(mode(&path), 0o600);
        assert_eq!(std::fs::read(&path).unwrap(), b"new");
    }

    #[test]
    fn a_symbolic_link_is_replaced_not_written_through() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("somebody-elses-file");
        std::fs::write(&target, b"untouched").unwrap();
        let path = dir.path().join("key.json");
        std::os::unix::fs::symlink(&target, &path).unwrap();

        create(&path).unwrap().write_all(b"new").unwrap();

        assert_eq!(std::fs::read(&target).unwrap(), b"untouched");
        assert!(std::fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_file());
        assert_eq!(mode(&path), 0o600);
    }

    #[test]
    fn a_connection_file_is_readable_by_its_owner_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("connection.json");
        std::fs::write(&path, b"{}").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();

        let connection_file = ConnectionFile::from_info(ConnectionInfo {
            control_port: 1,
            shell_port: 2,
            stdin_port: 3,
            hb_port: 4,
            iopub_port: 5,
            signature_scheme: "hmac-sha256".to_string(),
            key: "the-key".to_string(),
            transport: "tcp".to_string(),
            ip: "127.0.0.1".to_string(),
        });
        connection_file.to_file(&path).unwrap();

        assert_eq!(mode(&path), 0o600);
        let written: ConnectionInfo =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(written.key, "the-key");
    }

    #[test]
    fn a_registration_file_is_readable_by_its_owner_only() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("registration.json");
        std::fs::write(&path, b"{}").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();

        let registration_file =
            RegistrationFile::new("127.0.0.1".to_string(), 1234, Some("the-key".to_string()));
        registration_file.to_file(&path).unwrap();

        assert_eq!(mode(&path), 0o600);
        let written: RegistrationFile =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(written.key.as_deref(), Some("the-key"));
    }
}
