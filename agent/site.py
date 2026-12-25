from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import subprocess
import tarfile
import threading
import time
from collections import Counter
from datetime import datetime
from shlex import quote
from typing import TYPE_CHECKING
from urllib.parse import urlparse

import requests

from agent.base import AgentException, Base
from agent.bench_files import remove_file
from agent.database import Database
from agent.encryption_key import EncryptionKeyRotation
from agent.file_pruner import FilePruner
from agent.job import job, step
from agent.log_pruner import LogPruner
from agent.mariadb_client import password_env
from agent.offsite import get_rclone_provider, get_s3_client
from agent.streamed_upload import StreamedUploads
from agent.utils import b2mb, compute_file_hash, db_client_cli, db_dump_cli, get_size

if TYPE_CHECKING:
    from agent.bench import Bench

READS_KEY = "allow_reads_during_maintenance"
# Frappe v16 web processes can use a cached site config for this long
SITE_CONFIG_CACHE_SECONDS = 60
SITE_NAME_PATTERN = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")
DATABASE_SETTING_PATTERN = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]*")
LIB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "lib")


def quote_identifier(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


class Site(Base):
    def __init__(self, name: str, bench: Bench):
        super().__init__()

        if not SITE_NAME_PATTERN.fullmatch(name):
            raise ValueError(f"Invalid site name {name!r}")

        self.name = name
        self.bench = bench
        self.directory = os.path.join(self.bench.sites_directory, name)
        self.backup_directory = os.path.join(self.directory, ".migrate")
        self.logs_directory = os.path.join(self.directory, "logs")
        self.config_file = os.path.join(self.directory, "site_config.json")
        self.touched_tables_file = os.path.join(self.directory, "touched_tables.json")
        self.previous_tables_file = os.path.join(self.directory, "previous_tables.json")
        self.previous_reads_file = os.path.join(self.directory, "previous_reads.json")

        if os.path.islink(self.directory) or not os.path.isdir(self.directory):
            raise OSError(f"Path {self.directory} is not a directory")

        if not os.path.exists(self.config_file):
            raise OSError(f"Path {self.config_file} does not exist")

        self.database = self.config["db_name"]
        self.user = (
            self.config.get("db_user") or self.config["db_name"]
        )  # Prefer the db user specified in site config, fallback to db name for backward compatibility
        self.password = self.config["db_password"]
        self.host = self.config.get("db_host", self.bench.host)
        self.db_port = self.config.get("db_port", self.bench.db_port)
        self.validate_database_settings()

    def validate_database_settings(self):
        for setting in (self.database, self.user, self.host, self.db_port):
            # An empty setting is harmless, and the site can still serve requests
            if setting not in (None, "") and not DATABASE_SETTING_PATTERN.fullmatch(str(setting)):
                raise ValueError(f"Invalid database setting in the config of {self.name}")

    def shared_root(self, path: str) -> str:
        # The container can replace the site folder, but not the sites folder
        return self.bench.sites_directory

    def bench_execute(self, command, input=None):
        return self.bench.docker_execute(f"bench --site {self.name} {command}", input=input)

    def dump(self):
        return {"name": self.name}

    @step("Rename Site")
    def rename(self, new_name):
        os.rename(self.directory, os.path.join(self.bench.sites_directory, new_name))
        self.name = new_name

    @job("Run After Migrate Steps")
    def run_after_migrate_steps_job(self, admin_password):
        """
        Run after migrate steps

        Used to run after-migrate steps for when migrations break.
        """
        self.set_admin_password(admin_password)
        self.bench.setup_nginx()
        self.bench.server.reload_nginx()
        self.disable_maintenance_mode()
        self.enable_scheduler()

    @step("Install Apps")
    def install_apps(self, apps):
        data = {"apps": {}}
        output = []
        for app in apps:
            data["apps"][app] = {}
            log = data["apps"][app]
            if app != "frappe":
                log["install"] = self.bench_execute(f"install-app {quote(app)}")
                output.append(log["install"]["output"])
        data["output"] = "\n".join(output)
        return data

    @step("Install App on Site")
    def install_app(self, app):
        try:
            return self.bench_execute(f"install-app {quote(app)} --force")
        except AgentException as e:
            if "Error: no such option: --force" in e.data["output"]:
                return self.bench_execute(f"install-app {quote(app)}")  # not available in < v14
            raise

    @step("Uninstall App from Site")
    def uninstall_app(self, app):
        return self.bench_execute(f"uninstall-app {quote(app)} --no-backup --yes --force")

    @step("Restore Site")
    def restore_site(
        self,
        mariadb_root_password,
        admin_password,
        database_file,
        public_file,
        private_file,
    ):
        sites_directory = self.bench.sites_directory
        database_file = database_file.replace(sites_directory, "/home/frappe/frappe-bench/sites")
        public_file = public_file.replace(sites_directory, "/home/frappe/frappe-bench/sites")
        private_file = private_file.replace(sites_directory, "/home/frappe/frappe-bench/sites")

        public_file_option = f"--with-public-files {public_file}" if public_file else ""
        private_file_option = f"--with-private-files {private_file} " if private_file else ""

        _, temp_user, temp_password = self.bench.create_mariadb_user(
            self.name, mariadb_root_password, self.database
        )
        try:
            return self.bench_execute(
                "--force restore "
                f"--mariadb-root-username {temp_user} "
                f"--mariadb-root-password {temp_password} "
                f"--admin-password {quote(admin_password)} "
                f"{public_file_option} "
                f"{private_file_option} "
                f"{database_file}"
            )
        finally:
            self.bench.drop_mariadb_user(self.name, mariadb_root_password, self.database)

    @staticmethod
    def _safe_extract_tar(path: str, dest: str, strip: int = 0):
        """Extract a tar archive safely using Python tarfile.

        Strips ``strip`` leading path components from each member.
        Rejects symlinks, hardlinks, absolute paths, and parent-traversal.
        """
        with tarfile.open(path) as tar:
            members = tar.getmembers()
            valid = []
            for member in members:
                if member.issym() or member.islnk():
                    raise tarfile.ExtractError(f"Refusing to extract link: {member.name}")
                if os.path.isabs(member.name):
                    raise tarfile.ExtractError(f"Refusing absolute path: {member.name}")
                parts = member.name.split("/")
                if ".." in parts:
                    raise tarfile.ExtractError(f"Refusing parent traversal: {member.name}")
                if strip:
                    stripped = "/".join(parts[strip:])
                    if not stripped:
                        continue
                    member.name = stripped
                dest_real = os.path.realpath(dest)
                target = os.path.realpath(os.path.join(dest, member.name))
                if not target.startswith(dest_real + os.sep):
                    raise tarfile.ExtractError(f"Refusing path outside destination: {member.name}")
                valid.append(member)
            tar.extractall(path=dest, members=valid)

    @step("Restore Files")
    def restore_files(
        self,
        public_file=None,
        private_file=None,
    ):
        """Restore files from the given paths."""
        sites_directory = self.bench.sites_directory

        if public_file:
            dir_path = os.path.join(sites_directory, self.name, "public", "files")
            try:
                shutil.rmtree(dir_path, ignore_errors=True)
            finally:
                os.makedirs(dir_path, exist_ok=True)

            self._safe_extract_tar(
                public_file,
                dest=os.path.join(sites_directory, self.name),
                strip=2,
            )

        if private_file:
            dir_path = os.path.join(sites_directory, self.name, "private", "files")
            try:
                shutil.rmtree(dir_path, ignore_errors=True)
            finally:
                os.makedirs(dir_path, exist_ok=True)

            self._safe_extract_tar(
                private_file,
                dest=os.path.join(sites_directory, self.name),
                strip=2,
            )

    @step("Checksum of Downloaded Backup Files")
    def calculate_checksum_of_backup_files(self, database_file, public_file, private_file):
        database_file_sha256 = compute_file_hash(database_file, algorithm="sha256", raise_exception=False)

        data = f"""Database File
> File Name - {os.path.basename(database_file)}
> SHA256 Checksum - {database_file_sha256}\n"""
        if public_file:
            public_file_sha256 = compute_file_hash(public_file, algorithm="sha256", raise_exception=False)
            data += f"""\nPublic File
> File Name - {os.path.basename(public_file)}
> SHA256 Checksum - {public_file_sha256}\n"""
        if private_file:
            private_file_sha256 = compute_file_hash(private_file, algorithm="sha256", raise_exception=False)
            data += f"""\nPrivate File
> File Name - {os.path.basename(private_file)}
> SHA256 Checksum - {private_file_sha256}\n"""

        return {"output": data}

    @job("Restore Site")
    def restore_job(
        self,
        apps,
        mariadb_root_password,
        admin_password,
        database,
        public,
        private,
        sanitized_config_content,
        skip_failing_patches,
    ):
        files = self.bench.download_files(self.name, database, public, private)
        is_database_restoration_required = False
        try:
            if files["database"]:
                is_database_restoration_required = True

                # Apply the backed up site config (e.g. backup_encryption_key)
                # before restoring so `bench restore` can decrypt encrypted
                # backups using the original site's encryption key.
                if sanitized_config_content:
                    self.update_config(sanitized_config_content)

                self.restore_site(
                    mariadb_root_password,
                    admin_password,
                    files["database"],
                    files["public"],
                    files["private"],
                )
            else:
                self.restore_files(
                    public_file=files["public"],
                    private_file=files["private"],
                )
        except Exception:
            self.calculate_checksum_of_backup_files(files["database"], files["public"], files["private"])
            raise
        finally:
            self.bench.delete_downloaded_files(files["directory"])

        if is_database_restoration_required:
            self.uninstall_unavailable_apps(apps)
            self.migrate(skip_failing_patches=skip_failing_patches)
            self.set_admin_password(admin_password)
            self.enable_scheduler()

            self.bench.setup_nginx()
            self.bench.server.reload_nginx()

        return self.bench_execute("list-apps")

    @job("Migrate Site")
    def migrate_job(self, skip_failing_patches=False, activate=True):
        self.migrate(skip_failing_patches=skip_failing_patches)
        if activate:
            self.disable_maintenance_mode()

    @step("Reinstall Site")
    def reinstall(
        self,
        mariadb_root_password,
        admin_password,
    ):
        _, temp_user, temp_password = self.bench.create_mariadb_user(
            self.name, mariadb_root_password, self.database
        )
        try:
            return self.bench_execute(
                f"reinstall --yes "
                f"--mariadb-root-username {temp_user} "
                f"--mariadb-root-password {temp_password} "
                f"--admin-password {quote(admin_password)}"
            )
        finally:
            self.bench.drop_mariadb_user(self.name, mariadb_root_password, self.database)

    @job("Reinstall Site")
    def reinstall_job(
        self,
        mariadb_root_password,
        admin_password,
    ):
        return self.reinstall(mariadb_root_password, admin_password)

    @job("Install App on Site")
    def install_app_job(self, app):
        self.install_app(app)

    @job("Uninstall App on Site")
    def uninstall_app_job(self, app, offsite=None):
        backups = None
        if offsite:
            backup_files = self.backup(with_files=True)
            uploaded_files = (
                self.upload_offsite_backup(
                    backup_files, offsite, keep_files_locally_after_offsite_backup=False
                )
                if (backup_files)
                else {}
            )
            backups = {"backups": backup_files, "offsite": uploaded_files}
        self.uninstall_app(app)
        return backups

    @step("Update Site Configuration")
    def update_config(self, value, remove=None):
        """Pass Site Config value to update or replace existing site config.

        Args:
            value (dict): Site Config
            remove (list, optional): Keys sent in the form of a list will be
                popped from the existing site config. Defaults to None.
        """
        new_config = self.get_config(for_update=True)
        new_config.update(value)

        if remove:
            for key in remove:
                new_config.pop(key, None)

        self.set_config(new_config)

    @job("Add Domain", priority="high")
    def add_domain(self, domain):
        domains = set(self.config.get("domains", []))
        domains.add(domain)
        self.update_config({"domains": list(domains)})
        self.bench.setup_nginx()
        self.bench.server.reload_nginx()

    @job("Remove Domain", priority="high")
    def remove_domain(self, domain):
        domains = set(self.config.get("domains", []))
        domains.discard(domain)
        self.update_config({"domains": list(domains)})
        self.bench.setup_nginx()
        self.bench.server.reload_nginx()

    def create_database_access_credentials(self, mariadb_root_password: str):
        """Grant access to the database for the user from any host if not already granted."""
        database = self.db_instance(username="root", password=mariadb_root_password)

        # Check if the user already has access from any host
        query = f"SELECT host FROM mysql.user WHERE user = '{self.user}'"
        status, result = database.execute_query(query, as_dict=True)

        if not status:
            # Query failed for some reason?
            return None

        hosts = [row["Host"] for row in result[0]["output"]]
        if "%" in hosts:
            # User already has access from any host
            return {
                "database": self.database,
                "user": self.user,
                "password": self.password,
            }

        for host in hosts:
            database.rename_user(old_user=self.user, old_host=host, new_user=self.user, new_host="%")
            break  # Rename only the first occurrence mostly won't be needed by just in case

        return {"database": self.database, "user": self.user, "password": self.password}

    def revoke_database_access_credentials(self, user, mariadb_root_password):
        if user == self.user:
            # Do not revoke access for the main user
            return {}
        self.db_instance("root", mariadb_root_password).remove_user(user)
        return {}

    @job("Create Database User", priority="high")
    def create_database_user_job(self, user, password, mariadb_root_password):
        return self.create_database_user(user, password, mariadb_root_password)

    @step("Create Database User")
    def create_database_user(self, user, password, mariadb_root_password):
        if user == self.user:
            # Do not perform any operation for the main user
            return {}
        self.db_instance("root", mariadb_root_password).create_user(user, password)
        return {
            "database": self.database,
        }

    @job("Remove Database User", priority="high")
    def remove_database_user_job(self, user, mariadb_root_password):
        return self.remove_database_user(user, mariadb_root_password)

    @step("Remove Database User")
    def remove_database_user(self, user, mariadb_root_password):
        if user == self.user:
            # Do not perform any operation for the main user
            return {}
        self.db_instance("root", mariadb_root_password).remove_user(user)
        return {}

    @job("Modify Database User Permissions", priority="high")
    def modify_database_user_permissions_job(self, user, mode, permissions, mariadb_root_password):
        return self.modify_database_user_permissions(user, mode, permissions, mariadb_root_password)

    @step("Modify Database User Permissions")
    def modify_database_user_permissions(self, user, mode, permissions, mariadb_root_password):
        if user == self.user:
            # Do not perform any operation for the main user
            return {}
        self.db_instance("root", mariadb_root_password).modify_user_permissions(user, mode, permissions)
        return {}

    @job("Setup ERPNext", priority="high")
    def setup_erpnext(self, user, config):
        self.create_user(
            user["email"],
            user["first_name"],
            user["last_name"],
        )
        self.update_erpnext_config(config)
        return {"sid": self.sid(user["email"])}

    @job("Restore Site Tables", priority="high")
    def restore_site_tables_job(self, activate):
        self.restore_site_tables()
        if activate:
            self.disable_maintenance_mode()

    @step("Restore Site Tables")
    def restore_site_tables(self):
        data = {"tables": {}}
        with self.reads_blocked():
            for backup_file in os.listdir(self.backup_directory):
                backup_file_path = os.path.join(self.backup_directory, backup_file)
                self.open_shared(backup_file_path, "rb").close()  # Refuses a link
                data["tables"][backup_file] = self._load_table_dump(backup_file_path)
        return data

    @contextlib.contextmanager
    def reads_blocked(self):
        """Refuse all requests in maintenance mode while tables are restored.

        Frappe v16 serves reads in maintenance mode by default. A slow read locks its
        tables, and each DROP TABLE of the restore then waits for it.
        """
        config = self.get_config(for_update=True)
        # A killed job never puts the setting back, so its file still has the real one
        if not os.path.exists(self.previous_reads_file):
            with self.open_shared(self.previous_reads_file, "w") as f:
                json.dump({READS_KEY: config[READS_KEY]} if READS_KEY in config else {}, f)
        self.set_config({**config, READS_KEY: 0})
        try:
            yield
        finally:
            with self.open_shared(self.previous_reads_file) as f:
                previous = json.load(f)
            config = self.get_config(for_update=True)
            config.pop(READS_KEY, None)
            self.set_config({**config, **previous})
            os.remove(self.previous_reads_file)

    def _load_table_dump(self, backup_file):
        # Put back the rows the table had, even ones its JSON CHECK rejects
        return self.execute_db_client(
            "set -o pipefail && "
            f"gunzip -c {quote(backup_file)} | "
            # Older clients do not have the sandbox option, and ignore it with the loose prefix
            f"{db_client_cli()} --loose-sandbox --init-command='SET SESSION check_constraint_checks=0' "
            f"-h {self.host} -P {self.db_port} -u {self.user} {self.database}",
            executable="/bin/bash",
        )

    @step("Update ERPNext Configuration")
    def update_erpnext_config(self, value):
        config_file = os.path.join(self.directory, "journeys_config.json")
        with self.open_shared(config_file) as f:
            config = json.load(f)

        config.update(value)

        with self.open_shared(config_file, "w") as f:
            json.dump(config, f, indent=1, sort_keys=True)

    @step("Create User")
    def create_user(self, email, first_name, last_name, password=None):
        first_name = quote(first_name)
        last_name = quote(last_name)
        if password:
            password = quote(password)
        command = f"add-system-manager {quote(email)} --first-name {first_name} --last-name {last_name}"
        if password:
            command += f" --password {password}"
        return self.bench_execute(command)

    @step("Complete Setup Wizard")
    def complete_setup_wizard(self, data):
        payload = {"args": data}
        payload = quote(json.dumps(payload))
        command = f"execute frappe.desk.page.setup_wizard.setup_wizard.setup_complete --kwargs {payload}"
        return self.bench_execute(command)

    @job("Update Site Configuration", priority="high")
    def update_config_job(self, value, remove):
        self.update_config(value, remove)

    @job("Reset Site Usage", priority="high")
    def reset_site_usage_job(self):
        return self.reset_site_usage()

    @step("Reset Site Usage")
    def reset_site_usage(self):
        pattern = f"{self.database}|rate-limit-counter-[0-9]*"
        password = urlparse(self.bench.config.get("redis_cache")).password
        password_arg = f"-a {quote(password)}" if password else ""
        keys_command = f"redis-cli --raw -p 13000 {password_arg} KEYS {quote(pattern)}"
        keys = self.bench.docker_execute(keys_command)
        data = {"keys": keys, "get": [], "delete": []}
        for key in keys["output"].splitlines():
            get = self.bench.docker_execute(f"redis-cli -p 13000 {password_arg} GET {quote(key)}")
            delete = self.bench.docker_execute(f"redis-cli -p 13000 {password_arg} DEL {quote(key)}")
            data["get"].append(get)
            data["delete"].append(delete)
        return data

    @job("Update Saas Plan")
    def update_saas_plan(self, plan):
        self.update_plan(plan)

    @step("Update Saas Plan")
    def update_plan(self, plan):
        self.bench_execute(f"update-site-plan {quote(plan)}")

    def build_bypass_unlink_shim(self, out_path):
        """Compile the bypass_unlink LD_PRELOAD shim from source into ``out_path``.

        The shim is built fresh from ``lib/bypass_unlink.c`` via ``lib/Makefile``
        on every streaming backup. Compiling from source (instead of committing a
        prebuilt ``.so``) means there is no binary artifact that can be silently
        swapped: the trust surface is the small, reviewable C source. A native
        build also matches the container without arch juggling - Docker on Linux
        shares the host architecture, and glibc's backward compatibility lets a
        shim built against the host's glibc load inside the (same-or-newer-glibc)
        container.
        """
        try:
            subprocess.run(
                ["make", "-C", LIB_DIR, f"OUT={out_path}"],
                check=True,
                capture_output=True,
                text=True,
            )
        except FileNotFoundError as exc:
            raise AgentException(
                {"traceback": "make/gcc are required to build the bypass_unlink shim for streaming backups"}
            ) from exc
        except subprocess.CalledProcessError as exc:
            raise AgentException({"traceback": f"Failed to build bypass_unlink shim: {exc.stderr}"}) from exc

    @step("Backup Site")
    def backup(
        self,
        with_files=False,
        backup_path_db=None,
        backup_path_conf=None,
        backup_path_private_files=None,
        backup_path_files=None,
        streaming=False,
    ):
        with_files_flag = "--with-files" if with_files else ""
        db_arg = f"--backup-path-db {backup_path_db}" if backup_path_db else ""
        conf_arg = f"--backup-path-conf {backup_path_conf}" if backup_path_conf else ""
        files_arg = f"--backup-path-files {backup_path_files}" if backup_path_files else ""
        private_files_arg = (
            f"--backup-path-private-files {backup_path_private_files}" if backup_path_private_files else ""
        )

        if streaming:
            # The shim is LD_PRELOAD-ed into the in-container bench process. Rather
            # than ship a prebuilt binary (a swappable supply-chain artifact), we
            # compile it from source at backup time via lib/Makefile. A native
            # build matches the container automatically: Docker on Linux shares the
            # host architecture, and glibc is backward-compatible so a shim built
            # against the host's (older-or-equal) glibc loads inside the container.
            so_filename = "bypass_unlink.so"
            docker_backup_dir = os.path.dirname(backup_path_db)
            host_backup_dir = os.path.join(
                self.bench.directory,
                os.path.relpath(docker_backup_dir, "/home/frappe/frappe-bench"),
            )
            docker_so_path = os.path.join(docker_backup_dir, so_filename)
            host_so_path = os.path.join(host_backup_dir, so_filename)
            self.build_bypass_unlink_shim(host_so_path)
            try:
                # Frappe writes the DB backup in TWO sessions on backup_path_db: a
                # gzip metadata header it then CLOSES, then `mariadb-dump | gzip >>`.
                # On a FIFO the header close drops the writer count to 0, so the
                # O_RDONLY reader (rclone) hits a premature EOF and finalizes after
                # just the header - leaving the real dump with no reader (SIGPIPE or
                # hang). Hold one extra persistent writer (fd 3) on the DB FIFO for
                # the whole backup so the writer count never reaches 0 mid-stream;
                # releasing it afterwards gives rclone a single clean EOF spanning
                # header+dump. fd 3 writes nothing, so it adds no bytes. Only the DB
                # needs this - config and tars are each written in a single session.
                bench_argv = ["env", f"LD_PRELOAD={docker_so_path}", "bench", "--site", self.name, "backup"]
                if with_files:
                    bench_argv.append("--with-files")
                if backup_path_conf:
                    bench_argv += ["--backup-path-conf", backup_path_conf]
                if backup_path_files:
                    bench_argv += ["--backup-path-files", backup_path_files]
                if backup_path_private_files:
                    bench_argv += ["--backup-path-private-files", backup_path_private_files]
                if backup_path_db:
                    bench_argv += ["--backup-path-db", backup_path_db]
                bench_argv.append("--verbose")
                # Pass the FIFO path ($1) and the bench command ($2..) as positional
                # args to the holder script - never interpolated into shell syntax -
                # so a site name or path with shell metacharacters can't break out of
                # it. The shell keeps fd 3 open while the bench command runs, then
                # releases it.
                holder_script = 'exec 3> "$1"; shift; "$@"; rc=$?; exec 3>&-; exit $rc'
                backup_command = " ".join(
                    quote(part) for part in ["bash", "-c", holder_script, "_", backup_path_db, *bench_argv]
                )
                self.bench.docker_execute(backup_command)
            finally:
                # Always remove the shim, even if the backup command fails,
                # so it doesn't leak into the site's backups directory.
                with contextlib.suppress(FileNotFoundError):
                    os.remove(host_so_path)
        else:
            backup_command = (
                f"backup {with_files_flag} {conf_arg} {files_arg} {private_files_arg} {db_arg} --verbose"
            )
            self.bench_execute(backup_command)

        if streaming:
            return None
        return self.fetch_latest_backup(with_files=bool(with_files))

    @step("Upload Site Backup to S3")
    def upload_offsite_backup(self, backup_files, offsite, keep_files_locally_after_offsite_backup: bool):
        offsite_files = {}
        try:
            bucket, auth, prefix = (
                offsite["bucket"],
                offsite["auth"],
                offsite["path"],
            )
            s3 = get_s3_client(auth)

            for backup_file in backup_files.values():
                file_name = backup_file["file"].split(os.sep)[-1]
                offsite_path = os.path.join(prefix, file_name)
                offsite_files[file_name] = offsite_path

                with self.open_shared(backup_file["path"], "rb") as data:
                    s3.upload_fileobj(data, bucket, offsite_path)
        finally:
            if not keep_files_locally_after_offsite_backup:
                for backup_file in backup_files.values():
                    with contextlib.suppress(FileNotFoundError):
                        remove_file(backup_file["path"], self.bench.sites_directory)

        return offsite_files

    @step("Enable Maintenance Mode")
    def enable_maintenance_mode(self):
        return self._enable_maintenance_mode()

    def _enable_maintenance_mode(self):
        return self.bench_execute("set-maintenance-mode on")

    @step("Set Administrator Password")
    def set_admin_password(self, password):
        return self.bench_execute(f"set-admin-password {quote(password)}")

    @step("Wait for Enqueued Jobs")
    def wait_till_ready(self):
        WAIT_TIMEOUT = 300
        data = {"tries": []}
        start = time.time()
        is_ready = False
        while (time.time() - start) < WAIT_TIMEOUT:
            try:
                output = self.bench_execute("ready-for-migration")
                data["tries"].append(output)
                is_ready = True
                break
            except Exception as e:
                data["tries"].append(e.data)
                time.sleep(1)

        if not is_ready:
            raise Exception(
                f"Site not ready for migration after {WAIT_TIMEOUT}s."
                f" Site might have lot of jobs in queue. Try again later."
                f"{self.describe_queued_jobs()}"
            )

        return data

    def describe_queued_jobs(self) -> str:
        """Name the jobs that block the update, so the user knows which ones to look at"""
        try:
            jobs = self.get_queued_jobs()
        except Exception:
            # The step fails either way, a broken listing must not hide that error
            return ""
        if not jobs:
            return ""
        return f" Queued jobs: {json.dumps(jobs)}"

    def get_queued_jobs(self, limit: int = 20) -> dict[str, int]:
        """Queued and running background jobs of the site, as job name to count, largest count first"""
        kwargs = quote(json.dumps({"site": self.name, "key": "job_name"}))
        command = f"execute frappe.utils.background_jobs.get_jobs --kwargs {kwargs}"
        output = self.bench_execute(command)["output"]
        # `bench execute` prints nothing for an empty result, and warnings can come before the JSON
        lines = (output or "").strip().splitlines()
        if not lines:
            return {}
        names = json.loads(lines[-1]).get(self.name) or []
        return dict(Counter(str(name) for name in names).most_common(limit))

    @step("Clear Backup Directory")
    def clear_backup_directory(self):
        if os.path.exists(self.backup_directory):
            shutil.rmtree(self.backup_directory)
        os.mkdir(self.backup_directory)

    @step("Backup Site Tables")
    def tablewise_backup(self):
        tables = self.tables
        with self.open_shared(self.previous_tables_file, "w") as ptf:
            json.dump(tables, ptf, indent=4, sort_keys=True)

        dump_command = db_dump_cli()

        data = {"tables": {}}
        for table in tables:
            backup_file = os.path.join(self.backup_directory, f"{table}.sql.gz")
            output = self.execute_db_client(
                # The backup folder is new, so no file may be there yet
                "set -o pipefail -o noclobber && "
                f"{dump_command} --single-transaction --quick --lock-tables=false "
                f"-h {self.host} -P {self.db_port} -u {self.user} "
                f"-- {self.database} {quote(table)} "
                f" | gzip > {quote(backup_file)}",
                executable="/bin/bash",
            )
            data["tables"][table] = output
        return data

    @step("Run App Specific Scripts")
    def run_app_scripts(self, scripts: dict[str, str]):
        for app_name in scripts:
            script = scripts[app_name]
            self.bench_execute("console", input=script)

    @step("Migrate Site")
    def migrate(self, skip_search_index=False, skip_failing_patches=False):
        return self._migrate(
            skip_search_index,
            skip_failing_patches,
        )

    def _migrate(
        self,
        skip_search_index: bool = False,
        skip_failing_patches: bool = False,
    ):
        cmd = "migrate"
        if skip_search_index:
            cmd += " --skip-search-index"
        if skip_failing_patches:
            cmd += " --skip-failing"
        return self.bench_execute(cmd)

    @step("Log Touched Tables")
    def log_touched_tables(self):
        try:
            # It will either return the touched tables
            # or try to return the previous tables
            return self.tables_to_restore
        except Exception:
            # If both file is not there, assume no tables are touched
            return []

    @step("Build Search Index")
    def build_search_index(self):
        return self.bench_execute("build-search-index")

    @job("Clear Cache")
    def clear_cache_job(self):
        self.clear_cache()
        self.clear_website_cache()

    @step("Clear Cache")
    def clear_cache(self):
        return self.bench_execute("clear-cache")

    @step("Clear Website Cache")
    def clear_website_cache(self):
        return self.bench_execute("clear-website-cache")

    @step("Uninstall Unavailable Apps")
    def uninstall_unavailable_apps(self, apps_to_keep):
        installed_apps = json.loads(self.bench_execute("execute frappe.get_installed_apps")["output"])
        for app in installed_apps:
            if app not in apps_to_keep:
                self.bench_execute(f"remove-from-installed-apps {quote(app)}")
                self.bench_execute("clear-cache")

    @step("Disable Maintenance Mode")
    def disable_maintenance_mode(self):
        self._disable_maintenance_mode()

    def _disable_maintenance_mode(self):
        return self.bench_execute("set-maintenance-mode off")

    @step("Restore Touched Tables")
    def restore_touched_tables(self):
        return self._restore_touched_tables()

    def _restore_touched_tables(self):
        data = {"restored": {}}
        with self.reads_blocked():
            for table in self.tables_to_restore:
                backup_file = os.path.join(self.backup_directory, f"{table}.sql.gz")
                if os.path.exists(backup_file):
                    self.open_shared(backup_file, "rb").close()  # Refuses a link
                    data["restored"][table] = self._load_table_dump(backup_file)

            dropped_tables = self.drop_new_tables()
        data.update(dropped_tables)
        return data

    def drop_new_tables(self):
        new_tables = set(self.tables) - set(self.previous_tables)
        data = {"dropped": {}}
        for table in new_tables:
            output = self.execute_db_client(
                f"{db_client_cli()} -h {self.host} -P {self.db_port} -u {self.user} "
                f"{self.database} -e {quote(f'DROP TABLE {quote_identifier(table)}')}"
            )
            data["dropped"][table] = output
        return data

    @step("Pause Scheduler")
    def pause_scheduler(self):
        return self.bench_execute("scheduler pause")

    @step("Enable Scheduler")
    def enable_scheduler(self):
        return self.bench_execute("scheduler enable")

    @step("Resume Scheduler")
    def resume_scheduler(self):
        return self.bench_execute("scheduler resume")

    @job("Fix global search")
    def fix_global_search(self):
        self.truncate_global_search()
        self.rebuild_global_search_step()

    @step("Truncate Global Search Table")
    def truncate_global_search(self):
        # TRUNCATE recreates a crashed MyISAM table from its definition, even when REPAIR fails
        result = self.run_sql_query("TRUNCATE TABLE __global_search", commit=True, as_dict=False)
        if not result["success"]:
            raise AgentException({"traceback": f"Failed to truncate __global_search: {result['data']}"})
        return result

    @step("Rebuild global search")
    def rebuild_global_search_step(self):
        return self.bench_execute("rebuild-global-search")

    def fetch_site_status(self):
        data = {
            "scheduler": True,
            "web": True,
            "timestamp": str(datetime.now()),
        }
        try:
            ping_url = f"https://{self.name}/api/method/ping"
            data["web"] = requests.get(ping_url).status_code == 200
        except Exception:
            data["web"] = False

        doctor = self.bench_execute("doctor")
        if "inactive" in doctor["output"]:
            data["scheduler"] = False

        return data

    def get_timezone(self):
        return self.timezone

    def fetch_site_info(self, database_only=False):
        return {
            "config": self.config,
            "timezone": self.get_timezone(),
            "usage": self.get_usage(database_only=database_only),
        }

    def sid(self, user="Administrator"):
        code = f"""from frappe.auth import CookieManager, LoginManager
try:
    from frappe.utils import set_request
except ImportError:
    from frappe.tests import set_request

user = '{user}'
set_request(path="/")
frappe.local.cookie_manager = CookieManager()
frappe.local.login_manager = LoginManager()
frappe.local.request_ip = "127.0.0.1"
frappe.local.login_manager.login_as(user)
print(">>>" + frappe.session.sid + "<<<")
"""

        sid = None
        if (output := self.bench_execute("console", input=code)["output"]) and (
            res := re.search(r">>>(.*)<<<", output)
        ):
            sid = res.group(1)
        if (
            (not sid or sid == user or sid == "Guest")
            and (output := self.bench_execute(f"browse --user {quote(user)}")["output"])
            and (res := re.search(r"\?sid=([a-z0-9]*)", output))
        ):
            sid = res.group(1)
        return sid

    @property
    def timezone(self):
        query = (
            f"select defvalue from {self.database}.tabDefaultValue where"
            " defkey = 'time_zone' and parent = '__default'"
        )
        try:
            timezone = self.execute_db_client(
                f"{db_client_cli()} -h {self.host} -P {self.db_port} -u{self.database} "
                f'--connect-timeout 3 -sN -e "{query}"'
            )["output"].strip()
        except Exception:
            timezone = ""
        return timezone

    @property
    def tables(self):
        return self.execute_db_client(
            f"{db_client_cli()} --disable-column-names -B -e 'SHOW TABLES' "
            f"-h {self.host} -P {self.db_port} -u {self.user} {self.database}"
        )["output"].split("\n")

    @property
    def touched_tables(self):
        with self.open_shared(self.touched_tables_file) as f:
            return json.load(f)

    @property
    def previous_tables(self):
        with self.open_shared(self.previous_tables_file) as f:
            return json.load(f)

    @property
    def tables_to_restore(self):
        try:
            return self.touched_tables
        except Exception:
            return self.previous_tables

    @property
    def backup_encryption_enabled(self):
        # Frappe encrypts backups with a post-dump `gpg -c <file>` pass (which
        # reopens each dump path) ONLY when the System Settings "encrypt_backup"
        # checkbox is on. That pass is fundamentally incompatible with FIFO
        # streaming - a FIFO is drained once, so rclone consumes the plaintext
        # during the dump and gpg then blocks reopening a writer-less FIFO. The
        # setting lives in the site DB (tabSingles), not site_config (the key is
        # auto-generated into config only on the first encrypted backup), so we
        # read it the same way as `timezone`. On any failure assume it MAY be on:
        # skipping streaming yields a slower-but-correct encrypted backup, whereas
        # streaming an encrypted site would upload plaintext.
        query = (
            f"select value from {self.database}.tabSingles where "
            "doctype = 'System Settings' and field = 'encrypt_backup'"
        )
        try:
            # shell=True; quote every site_config-derived value so a password/host
            # with shell metacharacters can't execute in the agent process.
            value = self.execute_db_client(
                f"{db_client_cli()} -h {quote(self.host)} -P {quote(str(self.db_port))} "
                f"-u{quote(self.user)} "
                f"--connect-timeout 3 -sN -e {quote(query)}"
            )["output"].strip()
        except Exception:
            return True
        return value == "1"

    def streamed_backup_prefix(self, todays_dt: str) -> str:
        # Frappe's site slug goes before the marker, so its "*-{slug}-database.sql.gz"
        # glob for recent backups never matches one of these FIFOs.
        return f"{todays_dt}-{self.name.replace('.', '_')}-%stream%"

    @job("Backup Site", priority="backup")
    def backup_job(  # noqa: C901
        self,
        with_files=False,
        offsite=None,
        keep_files_locally_after_offsite_backup: bool = False,
        stream: bool = False,
    ):
        # Streaming pipes the dump through a FIFO straight to S3, but it can't
        # carry an ENCRYPTED backup: Frappe encrypts in a post-dump `gpg -c` pass
        # that reopens the (now drained, writer-less) FIFO and blocks forever - and
        # rclone would have uploaded plaintext anyway. So route encrypted sites to
        # the dump-to-disk + offsite-upload path, which produces a correct
        # encrypted (`-enc`) offsite backup.
        encrypted = self.backup_encryption_enabled

        # Stream straight to S3 only when explicitly requested and a local copy
        # isn't needed (streaming writes no files to disk). Every other case -
        # local-only, offsite without streaming, keep-locally, or encrypted - backs
        # up to disk first and uploads offsite afterwards if required.
        if not (offsite and stream) or keep_files_locally_after_offsite_backup or encrypted:
            backup_files = self.backup(with_files)
            uploaded_files = (
                self.upload_offsite_backup(backup_files, offsite, keep_files_locally_after_offsite_backup)
                if (offsite and backup_files)
                else {}
            )
        else:
            # The streaming uploads shell out to rclone. If it isn't on PATH the
            # reader threads would crash on Popen and the in-container backup would
            # hang writing to a reader-less FIFO; fail fast with a clear error.
            if not shutil.which("rclone"):
                raise AgentException(
                    {"traceback": "Streaming backup requires rclone, but it was not found on PATH."}
                )
            todays_dt = datetime.now().strftime("%Y%m%d_%H%M%S")
            file_prefix = self.streamed_backup_prefix(todays_dt)
            public_file = file_prefix + "-files.tar"
            db_file = file_prefix + "-database.sql.gz"
            private_file = file_prefix + "-private-files.tar"
            config_file = file_prefix + "-site_config_backup.json"

            files_to_stream = [config_file, db_file]
            if with_files:
                files_to_stream += [private_file, public_file]

            relative_path_to_backup_directory = f"sites/{self.name}/private/backups"
            backup_directory_from_root = os.path.join(self.bench.directory, relative_path_to_backup_directory)
            fifo_paths = {file: os.path.join(backup_directory_from_root, file) for file in files_to_stream}

            bucket, auth, prefix = offsite["bucket"], offsite["auth"], offsite["path"]

            # Maps the streamed filename to the backup "type" press expects
            # (database/site_config/public/private). Press keys off these types
            # to populate the Site Backup and Remote File records.
            file_types = {db_file: "database", config_file: "site_config"}
            if with_files:
                file_types[private_file] = "private"
                file_types[public_file] = "public"

            # Fail the job with a clear message if the offsite auth is missing a
            # required key (or carries an unsupported provider) instead of
            # letting a raw KeyError abort it with an opaque traceback.
            try:
                # press stores PROVIDER as a human label (e.g. "AWS S3"), not
                # rclone's provider name, so map it to (--s3-provider, endpoint).
                rclone_provider, endpoint = get_rclone_provider(auth)
                s3_flags = [
                    "--s3-provider",
                    rclone_provider,
                    "--s3-region",
                    auth["REGION"],
                    "--s3-endpoint",
                    endpoint,
                    "--s3-env-auth=true",
                ]
                # Credentials go via env (--s3-env-auth) instead of CLI flags so
                # they don't leak into the process table. GOMEMLIMIT/GOGC cap
                # rclone's Go heap so it stays a small earlyoom target. Built
                # once and reused for every rclone invocation (uploads AND the
                # lsjson size lookups in finalize_streamed_offsite_backup).
                s3_env = {
                    **os.environ,
                    "GOMEMLIMIT": "400MiB",
                    "GOGC": "20",
                    "AWS_ACCESS_KEY_ID": auth["ACCESS_KEY"],
                    "AWS_SECRET_ACCESS_KEY": auth["SECRET_KEY"],
                }
            except KeyError as e:
                raise AgentException(
                    {"traceback": f"Offsite backup auth missing/unsupported key: {e}"}
                ) from e

            # The local FIFO names must keep the "%stream%" marker so the
            # bypass_unlink.so LD_PRELOAD shim blocks the framework from deleting
            # them mid-stream. For the S3 object key, swap the sentinel for a plain
            # "stream" label so streamed backups stay identifiable while dropping
            # the "%" chars, which are unsafe in S3 keys and URLs.
            s3_names = {file: file.replace("%stream%-", "stream-") for file in files_to_stream}

            # Pick each object's S3 chunk size up front so a too-large artifact
            # fails here - before any FIFO/backup work - with a clear message
            # instead of OOMing mid-stream. On-disk source sizes are an upper
            # bound for the gzipped DB dump and the tars, so they're safe inputs.
            total_ram_bytes = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")

            def estimate_source_size(file):
                if file == db_file:
                    return self.get_database_size()
                if file == public_file:
                    public_files_dir = os.path.join(self.directory, "public", "files")
                    return get_size(public_files_dir) if os.path.isdir(public_files_dir) else 0
                if file == private_file:
                    private_files_dir = os.path.join(self.directory, "private", "files")
                    return get_size(private_files_dir) if os.path.isdir(private_files_dir) else 0
                return 0  # config backup is a few KB; the chunk floor covers it

            # Estimate each object's source size once (the DB query and dir walks
            # aren't free) and reuse it for both the chunk size and the upload
            # join backstop in finalize_streamed_offsite_backup.
            source_sizes = {file: estimate_source_size(file) for file in files_to_stream}
            chunk_sizes = {
                file: self.pick_stream_chunk_size(source_sizes[file], total_ram_bytes)
                for file in files_to_stream
            }

            # A reader thread blocks in open() until the backup command opens the
            # FIFO for writing. If the backup fails before that happens, the
            # thread would block forever - so threads are daemonized (they can
            # never keep the worker alive) and abort_event + the finally block
            # release them and remove the FIFOs no matter how we exit.
            abort_event = threading.Event()
            rclone_results = {}
            threads = []
            # Reader thread per file, so the failure path can tell a thread that
            # genuinely crashed from one merely still blocked in open() (the backup
            # died before writing that FIFO).
            reader_threads = {}
            # rclone rcat process per file (once started), so the failure path can
            # kill one still uploading before deleting its key - otherwise a slow
            # rcat could finalize a truncated object AFTER the delete.
            rclone_procs = {}

            def terminate_in_container_backup():
                # The streaming pipeline (`bench backup` -> mariadb-dump | gzip ->
                # FIFO) runs in the container via `docker exec`, and those processes
                # do NOT die when the host-side docker exec client dies. So any
                # abort - a failure mid-stream or the normal finally - must kill
                # them explicitly or they orphan and wedge forever. todays_dt is
                # unique to this backup and is in every one of their cmdlines.
                with contextlib.suppress(Exception):
                    self.bench.docker_execute(f"pkill -f {todays_dt}", non_zero_throw=False)

            # rclone rcat finalizes on a normal EOF and can't tell a complete
            # stream from one cut short, so a backup that fails mid-dump can leave
            # a truncated object in S3 that rclone "uploaded" (exit 0). Track
            # success and delete the streamed keys on any failure path.
            success = False
            try:
                # Frappe creates private/backups at site creation, but the
                # streaming path is the only one that writes here before
                # backup() runs - and docker_execute chdirs into the dir
                # (-w), so a missing dir would fail mkfifo with an opaque
                # "no such file or directory". Ensure it exists first.
                self.bench.docker_execute(f"mkdir -p {relative_path_to_backup_directory}")
                for file in files_to_stream:
                    self.bench.docker_execute(f"mkfifo {file}", subdir=relative_path_to_backup_directory)

                for file in files_to_stream:

                    def start_rclone(
                        fifo_path=fifo_paths[file],
                        file=file,
                        chunk_size=chunk_sizes[file],
                    ):
                        # Pre-record a failure sentinel: if this thread crashes
                        # before recording a result (rclone binary missing, or
                        # open()/Popen() raising), the SIGPIPE handler still has
                        # something concrete to surface. Overwritten on success.
                        rclone_results[file] = (None, "rclone reader thread crashed or never started")
                        with self.open_shared(fifo_path, "rb") as fd:
                            if abort_event.is_set():
                                # Released by the finally block after a failure; don't
                                # start an upload that would only push partial data.
                                # Not a failure - drop the sentinel so it isn't reported.
                                rclone_results.pop(file, None)
                                return
                            subproc = subprocess.Popen(
                                [
                                    "rclone",
                                    "rcat",
                                    *s3_flags,
                                    # Log the result and bytes sent, so the step output shows what rcat did
                                    "-v",
                                    "--stats",
                                    "1h",
                                    "--stats-one-line",
                                    # Keep rclone's memory footprint small. earlyoom (running on the
                                    # hosts) kills the highest OOM-score non-avoided process under
                                    # memory pressure; the DB is on its --avoid list, so a fat rclone
                                    # becomes the next victim mid-stream. A leaner rclone is both a
                                    # smaller target and adds less pressure. (--progress dropped: it's
                                    # a non-TTY pipe, so it only spammed captured stderr.)
                                    "--buffer-size",
                                    "0",
                                    # Chunk size caps BOTH the in-memory buffer AND the max object size
                                    # (chunk x 10,000 parts), so it's picked per object by
                                    # pick_stream_chunk_size() from the estimated artifact size and total RAM.
                                    # Safe to hold in memory only because upload-concurrency stays 1.
                                    "--s3-chunk-size",
                                    chunk_size,
                                    "--s3-upload-concurrency",
                                    "1",
                                    # Skip the bucket-exists pre-flight; it issues a CreateBucket that
                                    # the region-specific endpoint rejects with IllegalLocationConstraint.
                                    # The bucket already exists.
                                    "--s3-no-check-bucket",
                                    # Bound the upload so a stalled connection (S3
                                    # unreachable, half-open TCP) makes rclone exit on
                                    # its own instead of hanging the reader thread
                                    # forever. --timeout is the idle (no-bytes)
                                    # timeout; a healthy transfer never trips it.
                                    "--contimeout",
                                    "60s",
                                    "--timeout",
                                    "300s",
                                    # rcat can't replay stdin, so object-level retries
                                    # are pointless; keep per-chunk retries modest so a
                                    # persistent failure surfaces quickly.
                                    "--retries",
                                    "1",
                                    "--low-level-retries",
                                    "3",
                                    "--use-mmap",
                                    f":s3:{bucket}/{prefix}/{s3_names[file]}",
                                ],
                                stderr=subprocess.PIPE,
                                stdin=fd,
                                close_fds=True,
                                env=s3_env,
                            )
                            rclone_procs[file] = subproc
                        # communicate() drains stderr while waiting, so rclone
                        # can't deadlock filling the stderr pipe buffer.
                        err = subproc.communicate()[1].decode()
                        ret = subproc.returncode
                        rclone_results[file] = (ret, err)

                    t = threading.Thread(target=start_rclone, daemon=True)
                    threads.append(t)
                    reader_threads[file] = t
                    t.start()

                try:
                    backup_root = "/home/frappe/frappe-bench/"
                    backup_path_db = os.path.join(backup_root, relative_path_to_backup_directory, db_file)
                    backup_path_conf = os.path.join(
                        backup_root, relative_path_to_backup_directory, config_file
                    )
                    backup_path_files = (
                        os.path.join(backup_root, relative_path_to_backup_directory, public_file)
                        if with_files
                        else None
                    )
                    backup_path_private_files = (
                        os.path.join(backup_root, relative_path_to_backup_directory, private_file)
                        if with_files
                        else None
                    )
                    self.backup(
                        with_files,
                        backup_path_db=backup_path_db,
                        backup_path_conf=backup_path_conf,
                        backup_path_files=backup_path_files,
                        backup_path_private_files=backup_path_private_files,
                        streaming=True,
                    )
                except AgentException:
                    # The in-container backup fails with an opaque SIGPIPE whenever
                    # an rclone reader exits early. Give the reader threads a moment
                    # to record their exit codes, then surface the real cause.
                    for t in threads:
                        t.join(timeout=5)
                    # Classify each reader to find whether rclone actually caused
                    # the failure, vs the backup dying for its own reason:
                    #   ret == 0        -> uploaded cleanly, ignore.
                    #   ret int and !=0 -> rclone errored (ret<0 = signal/OOM,
                    #                      ret>0 = S3 auth/bucket/endpoint/network).
                    #   ret is None     -> thread never recorded a result. DEAD =>
                    #                      crashed (real cause); ALIVE => merely
                    #                      blocked in open() because the backup never
                    #                      wrote that FIFO - a symptom, not the cause,
                    #                      so it must not mask the real backup error.
                    rclone_failures = {}
                    for file, (ret, err) in rclone_results.items():
                        if ret == 0:
                            continue
                        if ret is None:
                            t = reader_threads.get(file)
                            if t is not None and t.is_alive():
                                continue  # blocked reader; backup died first
                            err = "rclone reader thread crashed before starting the upload"
                        rclone_failures[file] = {"exit": ret, "error": err}
                    if rclone_failures:
                        signal_killed = any(
                            isinstance(d["exit"], int) and d["exit"] < 0 for d in rclone_failures.values()
                        )
                        hint = (
                            " (negative exit = killed by a signal, likely OOM/earlyoom)"
                            if signal_killed
                            else ""
                        )
                        raise AgentException(
                            {
                                "traceback": (
                                    "Streaming backup failed: rclone upload(s) did not complete "
                                    f"cleanly{hint}; the in-container dump then died with SIGPIPE. "
                                    f"Per-file rclone exit code / stderr: {rclone_failures}"
                                )
                            }
                        )
                    # No genuine rclone failure - the backup failed on its own (any
                    # None readers were just blocked waiting for it). Re-raise the
                    # original AgentException with the real in-container traceback.
                    raise

                result = self.finalize_streamed_offsite_backup(
                    threads=threads,
                    rclone_results=rclone_results,
                    files_to_stream=files_to_stream,
                    s3_names=s3_names,
                    file_types=file_types,
                    s3_flags=s3_flags,
                    s3_env=s3_env,
                    bucket=bucket,
                    prefix=prefix,
                    total_source_bytes=sum(source_sizes.values()),
                )
                backup_files = result["backups"]
                uploaded_files = result["offsite"]
                success = True
            finally:
                abort_event.set()
                # Guarantee the in-container pipeline is gone - orphans don't die
                # with the docker exec client, so a failure on any path would
                # otherwise leave them wedged forever.
                terminate_in_container_backup()
                # Release any reader still blocked in open() (opening the FIFO
                # O_RDWR never blocks and presents a writer, so the reader unblocks,
                # sees abort_event, and returns without starting rclone). Do this
                # BEFORE the cleanup below so no new rclone registers and the join
                # doesn't wait on a stuck open().
                for path in fifo_paths.values():
                    with contextlib.suppress(OSError):
                        os.close(os.open(path, os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW))
                # On any failure, best-effort delete the streamed keys: rclone may
                # have finalized a truncated object on a normal EOF, and the job is
                # failing, so don't leave a partial object behind in S3.
                if not success:
                    # Kill any rclone still uploading (snapshot the dict - a reader
                    # thread may still be inserting into it), then join the readers
                    # so every rclone is reaped before we delete; nothing can
                    # finalize a truncated object after this.
                    for sp in list(rclone_procs.values()):
                        if sp.poll() is None:
                            with contextlib.suppress(Exception):
                                sp.kill()
                    for t in threads:
                        t.join(timeout=10)
                    for s3_name in s3_names.values():
                        with contextlib.suppress(Exception):
                            subprocess.run(
                                [
                                    "rclone",
                                    "deletefile",
                                    *s3_flags,
                                    "--contimeout",
                                    "60s",
                                    "--timeout",
                                    "60s",
                                    "--retries",
                                    "1",
                                    f":s3:{bucket}/{prefix}/{s3_name}",
                                ],
                                env=s3_env,
                                stdout=subprocess.DEVNULL,
                                stderr=subprocess.DEVNULL,
                                timeout=120,
                            )
                # Always remove the FIFOs - even if the backup failed before they
                # were written.
                for path in fifo_paths.values():
                    with contextlib.suppress(FileNotFoundError):
                        os.remove(path)

        return {"backups": backup_files, "offsite": uploaded_files}

    @step("Upload Site Backup to S3")
    def finalize_streamed_offsite_backup(
        self,
        threads,
        rclone_results,
        files_to_stream,
        s3_names,
        file_types,
        s3_flags,
        s3_env,
        bucket,
        prefix,
        total_source_bytes=0,
    ):
        # rclone has been streaming each FIFO to S3 while the backup was being
        # written; wait for those uploads to finish. (The FIFOs themselves are
        # always cleaned up by the caller's finally block.)
        #
        # The joins are bounded, but generously. FIFO backpressure (buffer-size
        # 0, upload-concurrency 1) throttles the writer to S3's speed, so the
        # bulk of a multi-GB/multi-hour upload happens during backup() - only
        # the final in-flight chunk is still draining here. rclone's own
        # --contimeout/--timeout make a *stalled* upload error out on its own, so
        # each thread terminates and we get a precise per-file failure below.
        #
        # JOIN_BACKSTOP is only a last resort for an rclone wedged despite its
        # timeouts. It's sized from the total data at a pessimistic 1 MB/s floor
        # (never below 30 min) so a genuinely slow-but-progressing link is never
        # cut off - it fires only when rclone is truly stuck, freeing the worker
        # slot instead of blocking it forever.
        FLOOR_BYTES_PER_SEC = 1 * 1024**2
        JOIN_BACKSTOP = max(30 * 60, (total_source_bytes or 0) // FLOOR_BYTES_PER_SEC)
        deadline = time.monotonic() + JOIN_BACKSTOP
        for t in threads:
            t.join(timeout=max(0, deadline - time.monotonic()))
        still_running = [t for t in threads if t.is_alive()]
        if still_running:
            raise AgentException(
                {
                    "traceback": (
                        f"{len(still_running)} rclone upload thread(s) still running "
                        f"after {JOIN_BACKSTOP}s; aborting so the worker isn't blocked "
                        "indefinitely (rclone may be wedged despite its --timeout)."
                    )
                }
            )

        # Fail the step if any stream didn't upload cleanly, otherwise press
        # would mark the backup successful for files that never reached S3.
        failed_uploads = {
            file: {"exit": ret, "error": err} for file, (ret, err) in rclone_results.items() if ret != 0
        }
        if failed_uploads or len(rclone_results) != len(files_to_stream):
            raise AgentException({"traceback": f"Streaming backup upload to S3 failed: {failed_uploads}"})

        # rcat can exit 0 and leave no object, so fail unless every object is in S3
        sizes, log = StreamedUploads(s3_flags, s3_env, bucket, prefix).verify(s3_names, rclone_results)

        # Rebuild the structured response press's backup callback expects:
        # `backups` keyed by type with file/size/url, and `offsite` mapping
        # each uploaded filename to its path inside the bucket.
        backup_files = {}
        uploaded_files = {}
        for file in files_to_stream:
            s3_name = s3_names[file]
            offsite_path = os.path.join(prefix, s3_name)
            backup_files[file_types[file]] = {
                "file": s3_name,
                "size": sizes[file],
                "url": f"https://{self.name}/backups/{s3_name}",
                "path": offsite_path,
            }
            uploaded_files[s3_name] = offsite_path

        return {"backups": backup_files, "offsite": uploaded_files, "output": log}

    @job("Optimize Tables")
    def optimize_tables_job(self, tables: list[str] | None):
        return self.optimize_tables(tables)

    @step("Optimize Tables")
    def optimize_tables(self, tables: list[str] | None = None):
        if not tables:
            tables = [row[0] for row in self.get_database_free_tables()]

        optimized_tables = []
        failed_optimizations = []

        for table in tables:
            query = f"OPTIMIZE TABLE {quote_identifier(table)}"
            try:
                self.execute_db_client(
                    f"{db_client_cli()} -sN -h {self.host} -P {self.db_port} "
                    f"-u{self.user} {self.database} -e {quote(query)}"
                )
                optimized_tables.append(table)
            except:  # noqa # pylint: disable=bare-except
                failed_optimizations.append(table)
                continue

        if not tables:
            return {"output": "No tables require optimization."}

        message_parts = []

        if optimized_tables:
            message_parts.append(
                f"Successfully optimized {len(optimized_tables)} table(s):\n- "
                + "\n- ".join(optimized_tables)
            )

        if failed_optimizations:
            message_parts.append(
                f"Failed to optimize {len(failed_optimizations)} table(s):\n- "
                + "\n- ".join(failed_optimizations)
            )

        return {"output": "\n\n".join(message_parts)}

    def fetch_prunable_logs(self):
        return LogPruner(self.db_instance()).stats()

    @job("Prune Logs")
    def prune_logs_job(self, doctypes: list[str], older_than_days: int):
        deleted = self.prune_logs(doctypes, older_than_days)
        # Deleted rows leave free pages in the table, so rebuild it to give the space back
        if pruned_tables := [table for table, rows in deleted.items() if rows]:
            self.optimize_tables(pruned_tables)
        return {"deleted": deleted}

    @step("Prune Logs")
    def prune_logs(self, doctypes: list[str], older_than_days: int):
        return LogPruner(self.db_instance()).prune(doctypes, older_than_days)

    @job("Prune Files")
    def prune_files_job(self, file_types: list[str], older_than_days: int):
        return {"deleted": self.prune_files(file_types, older_than_days)}

    @step("Prune Files")
    def prune_files(self, file_types: list[str], older_than_days: int):
        return FilePruner(self.directory, self.db_instance()).prune(file_types, older_than_days)

    @job("Rotate Encryption Key")
    def rotate_encryption_key_job(self):
        rotation = EncryptionKeyRotation(self)
        rotation.validate()
        in_maintenance_mode = bool(self.config.get("maintenance_mode"))
        if not in_maintenance_mode:
            self.enable_maintenance_mode()
        try:
            self.wait_for_config_cache()
            self.wait_till_ready()
            result = self.rotate_encryption_key(rotation)
            # Two-factor secrets are cached with the old key
            self.clear_cache()
        finally:
            # With the wrong key in its config, a live site would save passwords that are lost later
            if not in_maintenance_mode and rotation.config_matches_database:
                self.disable_maintenance_mode()
        return result

    @step("Wait for Config Cache")
    def wait_for_config_cache(self):
        """Wait until every process of the site has seen maintenance mode"""
        age = time.time() - os.path.getmtime(self.config_file)
        time.sleep(min(max(SITE_CONFIG_CACHE_SECONDS - age, 0), SITE_CONFIG_CACHE_SECONDS))

    @step("Rotate Encryption Key")
    def rotate_encryption_key(self, rotation: EncryptionKeyRotation):
        return rotation.run()

    @staticmethod
    def pick_stream_chunk_size(file_size_bytes, total_ram_bytes):
        """Pick an S3 multipart chunk size for an object streamed via `rclone rcat`.

        Chunk size caps both rclone's per-chunk RAM use and the max object size
        (chunk x rclone's 10,000-part limit), so it must scale with the artifact.
        Raises AgentException when even the smallest viable chunk would use an
        unsafe fraction of RAM - i.e. the box can't rcat-stream this object.
        """
        MAX_PARTS = 10_000
        MIN_CHUNK = 5 * 1024**2  # rclone's S3 minimum
        # Smallest chunk that fits this object in <10k parts, with ~2x headroom
        # for growth during the backup window.
        needed = (file_size_bytes * 2) // MAX_PARTS
        chunk = max(MIN_CHUNK, needed)
        # Round up to a tidy boundary (next multiple of 16 MiB)
        step = 16 * 1024**2
        chunk = ((chunk + step - 1) // step) * step
        # Safety: one chunk shouldn't exceed a fraction of total RAM. If it
        # does, the box is too small to stream this object via rcat - fail
        # loudly rather than OOM.
        ram_cap = total_ram_bytes // 16  # <= 1/16 of RAM per chunk
        if chunk > ram_cap:
            raise AgentException(
                {
                    "traceback": (
                        f"Artifact ~{file_size_bytes / 1024**3:.0f} GiB needs a "
                        f"{chunk / 1024**2:.0f} MiB chunk, exceeding the RAM-safe "
                        f"limit of {ram_cap / 1024**2:.0f} MiB. Box too small to "
                        f"rcat-stream this object; use temp-file + rclone copy."
                    )
                }
            )
        return f"{chunk // 1024**2}M"

    def fetch_latest_backup(self, with_files=True):
        databases, publics, privates, site_configs = [], [], [], []
        backup_directory = os.path.join(self.directory, "private", "backups")

        for file in os.listdir(backup_directory):
            path = os.path.join(backup_directory, file)
            if file.endswith("database.sql.gz") or file.endswith("database-enc.sql.gz"):
                databases.append(path)
            elif file.endswith("private-files.tar") or file.endswith("private-files-enc.tar"):
                privates.append(path)
            elif file.endswith("files.tar") or file.endswith("files-enc.tar"):
                publics.append(path)
            elif file.endswith("site_config_backup.json") or file.endswith("site_config_backup-enc.json"):
                site_configs.append(path)

        backups = {
            "database": {"path": max(databases, key=os.path.getmtime)},
            "site_config": {"path": max(site_configs, key=os.path.getmtime)},
        }

        if with_files:
            backups["private"] = {"path": max(privates, key=os.path.getmtime)}
            backups["public"] = {"path": max(publics, key=os.path.getmtime)}

        for backup in backups.values():
            file = os.path.basename(backup["path"])
            backup["file"] = file
            backup["size"] = os.stat(backup["path"]).st_size
            backup["url"] = f"https://{self.name}/backups/{file}"

        return backups

    def get_usage(self, database_only=False):
        """Returns Usage in bytes"""
        if database_only:
            # Only the database size is needed; skip the file-size walk.
            return {"database": b2mb(self.get_database_size())}

        backup_directory = os.path.join(self.directory, "private", "backups")
        public_directory = os.path.join(self.directory, "public")
        private_directory = os.path.join(self.directory, "private")

        return {
            "database": b2mb(self.get_database_size()),
            "public": b2mb(get_size(public_directory)),
            "private": b2mb(get_size(private_directory, ignore_dirs=["backups"])),
            "backups": b2mb(get_size(backup_directory)),
        }

    def get_database_size(self):
        config = {}
        with open(os.path.join(os.getcwd(), "config.json")) as f:
            config = json.load(f)

        try:
            if not config or config.get("disable_press_meta_for_database_size"):
                raise Exception("Press Meta is disabled for database size calculation")

            query = f'SELECT size FROM press_meta.schema_sizes WHERE `schema` = "{self.database}"'
            command = f"{db_client_cli()} -sN -h {self.host} -P {self.db_port} \
                    -u{self.user} -e '{query}'"
            database_size = self.execute_db_client(command).get("output")

        except Exception:
            # Fallback to old way if press_meta is not available

            # only specific to mysql/mariaDB. use a different query for postgres.
            # or try using frappe.db.get_database_size if possible
            query = (
                "SELECT SUM(`data_length` + `index_length`)"
                " FROM information_schema.tables"
                f' WHERE `table_schema` = "{self.database}"'
                " GROUP BY `table_schema`"
            )
            command = f"{db_client_cli()} -sN -h {self.host} -P {self.db_port} \
                -u{self.user} -e '{query}'"
            database_size = self.execute_db_client(command).get("output")

        try:
            assert database_size is not None, "Could not fetch database size"
            return int(database_size)
        except Exception:
            return 0

    def describe_database_table(self, doctype, columns=None):
        if not columns:
            columns = []

        command = f"describe-database-table --doctype {quote(doctype)} "
        for column in columns:
            command += f"--column {quote(column)} "
        try:
            output = self.bench_execute(command)["output"]
            return json.loads(output)
        except Exception:
            return {}

    @property
    def apps(self):
        return self.bench_execute("execute frappe.get_installed_apps")["output"]

    @property
    def apps_as_json(self):
        return json.loads(self.bench_execute("list-apps -f json")["output"])[self.name]

    @job("Add Database Index")
    def add_database_index(self, doctype, columns=None):
        if not columns:
            return
        self._add_database_index(doctype, columns)

    @step("Add Database Index With Bench Command")
    def _add_database_index(self, doctype, columns):
        command = f"add-database-index --doctype {quote(doctype)} "
        for column in columns:
            command += f"--column {quote(column)} "

        return self.bench_execute(command)

    def get_database_free_size(self):
        query = (
            "SELECT SUM(`data_free`)"
            " FROM information_schema.tables"
            f' WHERE `table_schema` = "{self.database}"'
            " GROUP BY `table_schema`"
        )
        command = f"{db_client_cli()} -sN -h {self.host} -P {self.db_port} -u{self.user} -e '{query}'"
        database_size = self.execute_db_client(command).get("output")

        try:
            return int(database_size)
        except Exception:
            return 0

    def get_database_free_tables(self):
        try:
            query = (
                "SELECT `table_name`,"
                " round((`data_free` / 1024 / 1024), 2)"
                " FROM information_schema.tables"
                f' WHERE `table_schema` = "{self.database}"'
                " AND ((`data_free` / (`data_length` + `index_length`)) > 0.2"
                " OR `data_free` > 100 * 1024 * 1024)"
            )
            command = f"{db_client_cli()} -sN -h {self.host} -P {self.db_port} -u{self.user} -e '{query}'"
            output = self.execute_db_client(command).get("output")
            return [line.split("\t") for line in output.splitlines()]
        except Exception:
            return []

    @job("Fetch Database Table Schema")
    def fetch_database_table_schema(self, include_table_size: bool = True, include_index_info: bool = True):
        database = self.db_instance()
        tables = {}
        table_schemas = self._fetch_database_table_schema(database, include_index_info=include_index_info)
        for table_name in table_schemas:
            tables[table_name] = {
                "columns": table_schemas[table_name],
            }

        if include_table_size:
            table_sizes = self._fetch_database_table_sizes(database)
            for table_name in table_sizes:
                if table_name not in tables:
                    continue
                tables[table_name]["size"] = table_sizes[table_name]

        return tables

    @step("Fetch Database Table Schema")
    def _fetch_database_table_schema(self, database: Database, include_index_info: bool = True):
        return database.fetch_database_table_schema(include_index_info=include_index_info)

    @step("Fetch Database Table Sizes")
    def _fetch_database_table_sizes(self, database: Database):
        return database.fetch_database_table_sizes()

    def run_sql_query(
        self,
        query: str,
        commit: bool = False,
        as_dict: bool = False,
        max_rows: int | None = None,
        max_statement_time: float | None = None,
    ):
        db = self.db_instance()
        # Without commit, a query only reads: the database refuses writes, not just a rollback
        success, output = db.execute_query(
            query,
            commit=commit,
            as_dict=as_dict,
            read_only=not commit,
            max_rows=max_rows,
            max_statement_time=max_statement_time,
        )
        response = {"success": success, "data": output}
        if not success and hasattr(db, "last_executed_query"):
            response["failed_query"] = db.last_executed_query
        return response

    @job("Analyze Slow Queries")
    def analyze_slow_queries_job(self, queries: list[dict], database_root_password: str) -> list[dict]:
        return self.analyze_slow_queries(queries, database_root_password)

    @step("Analyze Slow Queries")
    def analyze_slow_queries(self, queries: list[dict], database_root_password: str) -> list[dict]:
        from agent.database_optimizer import OptimizeDatabaseQueries

        """
        Args:
            queries (list[dict]): List of queries to analyze
                {
                    "example": "<complete query>",
                    "normalized": "<normalized query>",
                }
        """
        example_queries = [query["example"] for query in queries]
        optimizer = OptimizeDatabaseQueries(self, example_queries, database_root_password)
        analysis = optimizer.analyze()
        analysis_summary = {}  # map[query -> list[index_info_dict]
        for query, indexes in analysis.items():
            analysis_summary[query] = [index.to_dict() for index in indexes]

        result = []  # list[{example, normalized, suggested_indexes}]
        for query in queries:
            query["suggested_indexes"] = analysis_summary.get(query["example"], [])
            result.append(query)
        return {
            "result": result,
        }

    def fetch_summarized_database_performance_report(self, mariadb_root_password: str):
        database = self.db_instance(username="root", password=mariadb_root_password)
        return database.fetch_summarized_performance_report()

    def fetch_database_process_list(self, mariadb_root_password: str):
        return self.db_instance(username="root", password=mariadb_root_password).fetch_process_list()

    def kill_database_process(self, pid: str, mariadb_root_password: str):
        return self.db_instance(username="root", password=mariadb_root_password).kill_process(pid)

    def execute_db_client(self, command, executable=None):
        # The password stays out of argv, logs and job data
        with password_env(self.password) as env:
            return self.execute(command, executable=executable, env=env)

    def db_instance(self, username: str | None = None, password: str | None = None) -> Database:
        if not username:
            username = self.user
        if not password:
            password = self.password
        return Database(self.host, self.db_port, username, password, self.database)

    @property
    def job_record(self):
        return self.bench.server.job_record

    @property
    def step_record(self):
        return self.bench.server.step_record

    @step_record.setter
    def step_record(self, value):
        self.bench.server.step_record = value

    def generate_theme_files(self):
        self.bench_execute(
            "execute frappe.website.doctype.website_theme.website_theme.generate_theme_files_if_not_exist"
        )
