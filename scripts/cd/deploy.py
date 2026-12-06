"""Mac mini release packaging and SSH transport. No production values in logs."""

import base64
import hashlib
import importlib.util
import json
import os
import re
import shlex
import shutil
import subprocess
import tarfile
import tempfile
import time
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]


def release_identity_module():
    # Reuse the standard-library validator shipped to the host; no second
    # implementation of config/layer/architecture equivalence in the exporter.
    spec = importlib.util.spec_from_file_location(
        "qs_ai_release_identity", ROOT / "deploy/serverA/deploy.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def release_directory_command(target: str, user: str) -> str:
    # mkdir without -p for the immutable release itself rejects reused IDs before
    # uploading files. Parent initialization does not replace rollback materials.
    return (
        "sudo -n mkdir -p /opt/qs-ai/releases && "
        f"sudo -n mkdir {target} && sudo -n chown {user} /opt/qs-ai /opt/qs-ai/releases {target} "
        f"&& chmod 700 /opt/qs-ai {target}"
    )


def required(environment: dict, name: str) -> str:
    value = environment.get(name, "")
    if not value or "\x00" in value:
        raise ValueError(f"Missing or invalid {name}")
    return value


def database_url(environment: dict) -> str:
    from sqlalchemy import URL

    database = environment.get("MYSQL_DATABASE") or environment.get("MYSQL_DBNAME")
    if not database:
        raise ValueError("Missing MYSQL_DATABASE")
    if (
        environment.get("MYSQL_DATABASE")
        and environment.get("MYSQL_DBNAME")
        and environment["MYSQL_DATABASE"] != environment["MYSQL_DBNAME"]
    ):
        raise ValueError("MYSQL_DATABASE and MYSQL_DBNAME disagree")
    port = int(environment.get("MYSQL_PORT") or "3306")
    if not 1 <= port <= 65535:
        raise ValueError("Invalid MYSQL_PORT")
    return URL.create(
        "mysql+asyncmy",
        username=required(environment, "MYSQL_USERNAME"),
        password=required(environment, "MYSQL_PASSWORD"),
        host=required(environment, "MYSQL_HOST"),
        port=port,
        database=database,
    ).render_as_string(hide_password=False)


def runtime_config(environment: dict) -> dict:
    # Compose processes interpolation in JSON too.
    url = database_url(environment).replace("$", "$$")
    mode = required(environment, "MYSQL_TLS_MODE")
    if mode != "VERIFY_IDENTITY":
        raise ValueError("Production requires MySQL VERIFY_IDENTITY")
    ca_ref = required(environment, "MYSQL_TLS_CA_REF")
    if not re.fullmatch("[0-9a-f]{40}", ca_ref):
        raise ValueError("Production MySQL CA must use an immutable infra SHA")
    values = {
        "MYSQL_TLS_CA_REF": ca_ref,
        "QS_AI_DATABASE_URL": url,
        "QS_AI_DATABASE_TLS_MODE": mode,
        "QS_AI_DATABASE_TLS_CA_FILE": "/etc/qlume/mysql/ca-chain.pem",
    }
    runtime = {"services": {"qs-ai": {"environment": values}}}
    flags = {}
    for name in ("EXECUTION", "GOVERNANCE", "EVALUATION", "MODEL_V2_WRITES", "CANDIDATE_MODE"):
        key = f"QS_AI_{name}_ENABLED"
        value = environment.get(key, "false")
        if value not in {"true", "false"}:
            raise ValueError(f"{key} must be true or false")
        flags[name] = value == "true"
    values.update(
        {
            "QS_AI_GENERATION__ENABLED": str(flags["EXECUTION"]).lower(),
            "QS_AI_GRPC__GOVERNANCE_ENABLED": str(flags["GOVERNANCE"]).lower(),
            "QS_AI_EVALUATION__ENABLED": str(flags["EVALUATION"]).lower(),
            "QS_AI_MODELS__V2_WRITES_ENABLED": str(flags["MODEL_V2_WRITES"]).lower(),
        }
    )
    values["QS_AI_EVALUATION__CANDIDATE_MODE_ENABLED"] = str(flags["CANDIDATE_MODE"]).lower()
    for name, target, default in (
        ("EVALUATION_PARALLEL_CALLS", "EVALUATION__PARALLEL_CALLS", 1),
        ("EVALUATION_PER_RUN_PARALLEL_CALLS", "EVALUATION__PER_RUN_PARALLEL_CALLS", 1),
        ("EVALUATION_CONCURRENCY", "EVALUATION__CONCURRENCY", 1),
        ("DEEPSEEK_TOTAL_CAPACITY", "MODEL_CAPACITY__DEEPSEEK__TOTAL", 2),
        ("ZHIPU_TOTAL_CAPACITY", "MODEL_CAPACITY__ZHIPU__TOTAL", 2),
    ):
        value = str(environment.get(f"QS_AI_{name}") or default)
        if not value.isdigit() or not 1 <= int(value) <= 32:
            raise ValueError(f"QS_AI_{name} must be an integer between 1 and 32")
        if "TOTAL_CAPACITY" in name and int(value) < 2:
            raise ValueError("Provider capacity must preserve one generation slot")
        values[f"QS_AI_{target}"] = value
    # Delivery remains active even when new generation is disabled.
    address = required(environment, "QS_AI_QS_ADDRESS")
    if (
        not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*:[0-9]{1,5}", address)
        or not 1 <= int(address.rsplit(":", 1)[1]) <= 65535
    ):
        raise ValueError("Expected QS internal host:port")
    values["QS_AI_GRPC__ACCESS_ADDRESS"] = address
    values["QS_AI_GRPC__RESULT_ADDRESS"] = address
    if flags["EXECUTION"] or flags["EVALUATION"]:
        endpoint = required(environment, "QS_AI_MODEL_ENDPOINT")
        parsed = urlsplit(endpoint)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.fragment
        ):
            raise ValueError("Expected HTTPS model endpoint without embedded credentials")
        old = environment.get("QS_AI_MODEL_API_KEY", "")
        new = environment.get("QS_AI_DEEPSEEK_API_KEY", "")
        if old and new and old != new:
            raise ValueError("DeepSeek credential aliases disagree")
        credential = required({"QS_AI_DEEPSEEK_API_KEY": new or old}, "QS_AI_DEEPSEEK_API_KEY")
        if not credential.strip():
            raise ValueError("Missing model credential")
        values["QS_AI_GENERATION__ENDPOINT"] = endpoint.replace("$", "$$")
        values["QS_AI_DEEPSEEK_API_KEY"] = credential.replace("$", "$$")
        if environment.get("QS_AI_ZHIPU_API_KEY"):
            zhipu = required(environment, "QS_AI_ZHIPU_API_KEY")
            if not zhipu.strip():
                raise ValueError("Missing Zhipu credential")
            values["QS_AI_ZHIPU_API_KEY"] = zhipu.replace("$", "$$")

    bind_messaging(runtime, environment.get("QS_AI_MESSAGING_BINDING", ""))
    return runtime


def bind_messaging(runtime: dict, raw: str) -> None:
    """Only non-secret reviewed options; derive immutable, individual read-only mounts."""
    if not raw:
        raise ValueError("Final transaction binding required; contents withheld")
    try:
        if len(raw.encode()) > 16384:
            raise ValueError

        def unique(pairs):
            value = {}
            for key, item in pairs:
                if key in value:
                    raise ValueError
                value[key] = item
            return value

        binding = json.loads(raw, object_pairs_hook=unique)
        expected = {
            "binding_revision",
            "enabled",
            "provider",
            "rocketmq",
            "publish_enabled",
            "transactions",
            "signing_key_file",
            "decrypt_key_files",
            "qs_signer_files",
            "qs_recipient_key_file",
            "max_in_flight",
        }
        if (
            not isinstance(binding, dict)
            or binding.get("provider") != "rocketmq"
            or set(binding) != expected
            or binding["enabled"] is not True
        ):
            raise ValueError
        release_identity_module().validate_transaction_binding(binding["transactions"])
        revision = binding.pop("binding_revision")
        if not isinstance(revision, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,63}", revision):
            raise ValueError
        if type(binding["max_in_flight"]) is not int or binding["max_in_flight"] != 1:
            raise ValueError
        paths = set()

        def key_path(path, role, expected=None):
            if not isinstance(path, str) or not path.startswith("/run/qs-ai-jose/"):
                raise ValueError
            filename = path.removeprefix("/run/qs-ai-jose/")
            kid = filename.removesuffix(".json")
            if not filename.endswith(".json") or not re.fullmatch(
                re.escape(role) + r"\.[a-z0-9][a-z0-9._-]{0,63}", kid
            ):
                raise ValueError
            if expected is not None and expected != kid:
                raise ValueError
            paths.add(path)

        key_path(binding["signing_key_file"], "ai.sign")
        key_path(binding["qs_recipient_key_file"], "qs.encrypt")
        for field, role in (("decrypt_key_files", "ai.encrypt"), ("qs_signer_files", "qs.sign")):
            mapping = binding[field]
            if not isinstance(mapping, dict) or not 1 <= len(mapping) <= 8:
                raise ValueError
            for kid, path in mapping.items():
                key_path(path, role, kid)
        rocketmq_paths = []
        config = binding["rocketmq"]
        if (
            not isinstance(config, dict)
            or set(config) != {"endpoint", "credentials_file", "ca_file", "routes_file"}
            or type(binding["publish_enabled"]) is not bool
        ):
            raise ValueError
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*:[0-9]{1,5}", config["endpoint"]):
            raise ValueError
        if not 1 <= int(config["endpoint"].rsplit(":", 1)[1]) <= 65535:
            raise ValueError
        for field, filename in (
            ("credentials_file", "credentials.json"),
            ("ca_file", "ca.crt"),
            ("routes_file", "routes.json"),
        ):
            if config[field] != "/run/qs-ai-rocketmq/" + filename:
                raise ValueError
            rocketmq_paths.append(config[field])
        service = runtime["services"]["qs-ai"]
        service["environment"]["QS_AI_MESSAGING"] = json.dumps(binding, sort_keys=True).replace(
            "$", "$$"
        )
        service["volumes"] = [
            {
                "type": "bind",
                "source": "/var/lib/fangcun-m4-materials/qs-ai-messaging/versions/"
                + revision
                + "/"
                + path.rsplit("/", 1)[1],
                "target": path,
                "read_only": True,
                "bind": {"create_host_path": False},
            }
            for path in sorted(paths)
        ]
        if rocketmq_paths:
            service["environment"]["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"] = binding["rocketmq"][
                "ca_file"
            ]
            service["volumes"].extend(
                {
                    "type": "bind",
                    "source": "/var/lib/fangcun-m4-materials/qs-ai-messaging/versions/"
                    + revision
                    + "/rocketmq/"
                    + path.rsplit("/", 1)[1],
                    "target": path,
                    "read_only": True,
                    "bind": {"create_host_path": False},
                }
                for path in rocketmq_paths
            )
    except (ValueError, TypeError, KeyError, AttributeError):
        raise ValueError("Invalid reviewed MQ deployment binding; contents withheld") from None


def messaging_binding_digest(runtime: dict) -> str | None:
    service = runtime["services"]["qs-ai"]
    options = service["environment"].get("QS_AI_MESSAGING")
    if options is None:
        return None
    metadata = {"options": options, "volumes": service.get("volumes", [])}
    return hashlib.sha256(
        json.dumps(metadata, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def write_registry_auth(directory: Path, environment: dict) -> None:
    """Use QS's isolated auth file; docker login may select macOS Keychain."""
    registry = required(environment, "ALIYUN_ACR_REGISTRY")
    username = required(environment, "ALIYUN_ACR_USERNAME")
    password = required(environment, "ALIYUN_ACR_PASSWORD")
    auth = base64.b64encode(f"{username}:{password}".encode()).decode()
    path = directory / "config.json"
    # Creation mode is explicit even when called outside main's private umask.
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as stream:
        json.dump({"auths": {registry: {"auth": auth}}}, stream)


class CommandFailure(RuntimeError):
    def __init__(self, phase: str, exit_code: int, kind: str):
        self.kind = kind
        super().__init__(f"{phase} failed: exit={exit_code} kind={kind}; raw output suppressed")


def run(phase: str, args: list[str], **kwargs) -> str:
    print(f"{phase}: started", flush=True)
    result = subprocess.run(args, capture_output=True, text=True, timeout=1800, **kwargs)
    if result.returncode:
        kind = export_failure_kind(((result.stderr or "") + "\n" + (result.stdout or "")).encode())
        raise CommandFailure(phase, result.returncode, kind)
    return result.stdout


def remote_operation(
    phase: str, ssh: list[str], script: str, arguments: list[str], env: dict
) -> str:
    """Only the server's fixed material verifier consumes this optional credential."""
    password = env.get("SVRA_SUDO_PASSWORD", "")
    if not password:
        return run(phase, [*ssh, " ".join(["python3", "-B", script, *arguments])])
    if any(c in password for c in "\x00\r\n") or len(password.encode()) > 4096:
        raise ValueError("Invalid material authentication credential")
    return run(
        phase,
        [*ssh, " ".join(["python3", "-B", script, "--material-password-stdin", *arguments])],
        input=json.dumps({"material_password": password}),
    )


def export_failure_kind(raw: bytes) -> str:
    """Allowlisted categories only; daemon stderr may contain private registry details."""
    owned = re.search(
        rb"(?m)^QS_AI_HANDOFF_FAILURE:"
        rb"(initialization|runtime_identity|inventory|image_source|compose_source|runtime_binding|"
        rb"checkpoint_identity|checkpoint_files|checkpoint_binding|offline_preflight|"
        rb"schema_contract|schema_probe|live_tls|runtime_recheck|checkpoint_receipt|"
        rb"checkpoint_review|checkpoint_adoption|material_receipt|material_tool|"
        rb"mq_key_files|tls_files|compose_validation)"
        rb":([A-Za-z_]+)$",
        raw,
    )
    if owned:
        known = {
            b"PermissionError",
            b"FileNotFoundError",
            b"DeploymentError",
            b"ValueError",
            b"JSONDecodeError",
            b"TypeError",
            b"KeyError",
            b"IndexError",
        }
        kind = owned[2].decode("ascii").lower() if owned[2] in known else "unexpected"
        return "handoff_" + owned[1].decode("ascii") + "_" + kind
    message = raw.lower()
    for category, patterns in (
        ("no_space", (b"no space left", b"disk full", b"not enough space")),
        (
            "missing_content",
            (b"blob not found", b"missing blob", b"manifest unknown", b"no such manifest"),
        ),
        ("registry_auth", (b"unauthorized", b"authentication required", b"pull access denied")),
        ("registry_rate_limit", (b"toomanyrequests", b"too many requests")),
        ("registry_tls", (b"x509:", b"certificate verify failed")),
        ("network_unavailable", (b"i/o timeout", b"no such host", b"tls handshake timeout")),
        ("permission_denied", (b"permission denied", b"access denied")),
        (
            "daemon_unavailable",
            (b"cannot connect", b"connection refused", b"daemon is not running"),
        ),
    ):
        if any(pattern in message for pattern in patterns):
            return category
    if b"content digest" in message and b"not found" in message:
        return "missing_content"
    if (
        b"failed to fetch oauth token" in message or b"failed to do request" in message
    ) and re.search(rb"\b(?:unexpected )?eof\b|connection reset by peer", message):
        return "network_unavailable"
    return "unclassified"


def pull_image(image: str, environment: dict) -> None:
    # Retrying a digest pull is safe; never retry remote deployment writes here.
    for attempt in range(3):
        try:
            run(
                "image pull",
                ["docker", "pull", "--platform", "linux/amd64", image],
                env=environment,
            )
            return
        except CommandFailure as error:
            if error.kind != "network_unavailable" or attempt == 2:
                raise
            print(f"image pull: transient network failure, retry {attempt + 1}/2", flush=True)
            time.sleep((2, 5)[attempt])


def export_image(image: str, archive: Path, environment: dict, timeout: float = 1800) -> None:
    """Stream into a private compressed file; check both children before publishing."""
    if timeout <= 0:
        raise ValueError("Image export timeout must be positive")
    exporter = compressor = None
    temporary = None
    deadline = time.monotonic() + timeout
    print("image export: started", flush=True)
    try:
        with (
            tempfile.NamedTemporaryFile(
                dir=archive.parent, suffix=".tar.gz.tmp", delete=False
            ) as target,
            tempfile.TemporaryFile() as export_errors,
            tempfile.TemporaryFile() as compression_errors,
        ):
            temporary = Path(target.name)
            exporter = subprocess.Popen(
                ["docker", "save", image],
                stdout=subprocess.PIPE,
                stderr=export_errors,
                env=environment,
            )
            compressor = subprocess.Popen(
                ["gzip", "-1", "-c"],
                stdin=exporter.stdout,
                stdout=target,
                stderr=compression_errors,
                env=environment,
            )
            exporter.stdout.close()
            compressed = compressor.wait(timeout=max(0, deadline - time.monotonic()))
            exported = exporter.wait(timeout=max(0, deadline - time.monotonic()))
            if compressed or exported:
                export_errors.seek(0)
                compression_errors.seek(0)
                export_kind = export_failure_kind(export_errors.read(16384))
                compression_kind = export_failure_kind(compression_errors.read(16384))
                free_mib = shutil.disk_usage(archive.parent).free // (1024 * 1024)
                raise RuntimeError(
                    f"Image export failed: docker_exit={exported} docker_kind={export_kind} "
                    f"gzip_exit={compressed} gzip_kind={compression_kind} "
                    f"archive_disk_free_mib={free_mib}; raw output suppressed"
                )
        run("gzip integrity", ["gzip", "-t", str(temporary)])
        # A short garbage stream can be accepted as an empty archive by GNU tar.
        # Read entries without extracting layers or accumulating a large file list.
        try:
            manifest_found = False
            with tarfile.open(temporary, "r|gz") as package:
                for member in package:
                    if member.isfile():
                        content = package.extractfile(member)
                        assert content is not None
                        with content:
                            while content.read(1024 * 1024):
                                if time.monotonic() >= deadline:
                                    raise subprocess.TimeoutExpired("archive integrity", timeout)
                        manifest_found |= member.name == "manifest.json"
            if not manifest_found:
                raise RuntimeError("Image archive has no manifest")
        except (tarfile.TarError, EOFError, OSError):
            raise RuntimeError("Image archive is invalid; raw output suppressed") from None
        os.replace(temporary, archive)
    finally:
        for process in (compressor, exporter):
            if process is not None:
                if process.poll() is None:
                    process.kill()
                process.wait()
        if exporter is not None and exporter.stdout is not None:
            exporter.stdout.close()
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def record_deployment(ssh: list[str]) -> None:
    # Remote state is written only after health, image and schema verification.
    # It also identifies the actual target of rollback, not the workflow source SHA.
    state = json.loads(run("deployment receipt", [*ssh, "cat /opt/qs-ai/state.json"]))
    current = state.get("current", "")
    if not isinstance(current, str) or not re.fullmatch(r"[0-9a-f]{40}-[A-Za-z0-9_.-]+", current):
        raise RuntimeError("Invalid deployed release receipt")
    revision = current[:40]
    Path("deployment-receipt.json").write_text(
        json.dumps({"revision": revision, "release": current})
    )
    if output := os.environ.get("GITHUB_OUTPUT"):
        with Path(output).open("a") as stream:
            stream.write(f"actual_revision={revision}\n")


def record_preparation(ssh: list[str], release_id: str, package: Path) -> None:
    """Bind a preparation receipt to exactly the uploaded, still-inactive materials."""
    receipt = json.loads(
        run(
            "prepared release receipt",
            [*ssh, f"cat /opt/qs-ai/releases/{release_id}/prepared.json"],
        )
    )
    manifest = json.loads((package / "manifest.json").read_text())
    expected = {
        "version": 1,
        "prepared": True,
        "release": release_id,
        "release_id": release_id,
        "revision": manifest["revision"],
        "source_image_id": manifest["image_id"],
        "archive_sha256": manifest["archive_sha256"],
        "registry_digest": manifest["digest"],
        **{
            key + "_sha256": hashlib.sha256((package / name).read_bytes()).hexdigest()
            for key, name in (
                ("manifest", "manifest.json"),
                ("runtime", "runtime.json"),
                ("compose", "compose.yaml"),
            )
        },
    }
    try:
        if (
            set(receipt) != set(expected) | {"image_id", "expected_heads"}
            or receipt["prepared"] is not True
            or any(receipt[key] != value for key, value in expected.items())
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", receipt["image_id"])
            or not isinstance(receipt["expected_heads"], list)
            or len(receipt["expected_heads"]) != 1
            or not re.fullmatch(r"[0-9]{4}_[a-z0-9_]+", receipt["expected_heads"][0])
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise RuntimeError(
            "Release preparation receipt binding invalid; contents withheld"
        ) from None
    path = Path("release-receipt.json")
    path.write_text(json.dumps(receipt, sort_keys=True) + "\n")
    path.chmod(0o600)
    if output := os.environ.get("GITHUB_OUTPUT"):
        with Path(output).open("a") as stream:
            stream.write(f"release_id={release_id}\nrevision={manifest['revision']}\n")


def ssh_transport(env: dict, work: Path):
    host, user = required(env, "SVRA_HOST"), required(env, "SVRA_USERNAME")
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*", host):
        raise ValueError("Invalid SSH host")
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_-]*", user):
        raise ValueError("Invalid SSH user")
    port = int(env.get("SVRA_SSH_PORT") or "22")
    if not 1 <= port <= 65535:
        raise ValueError("Invalid SSH port")
    key, hosts = work / "key", work / "known_hosts"
    key.write_text(required(env, "SVRA_SSH_KEY") + "\n")
    public_key = required(env, "SVRA_HOST_PUBLIC_KEY").strip()
    if not re.fullmatch(r"ssh-ed25519 [A-Za-z0-9+/=]+(?: [^\r\n]+)?", public_key):
        raise ValueError("Expected verified serverA ed25519 host public key")
    hosts.write_text(f"[{host}]:{port} {public_key}\n{host} {public_key}\n")
    common = [
        "-o",
        "BatchMode=yes",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        f"UserKnownHostsFile={hosts}",
        "-o",
        "ConnectTimeout=20",
        "-i",
        str(key),
    ]
    ssh = ["ssh", *common, "-p", str(port), f"{user}@{host}"]
    scp = ["scp", *common, "-P", str(port)]
    return ssh, scp, host, user


def package_image(env: dict, work: Path, revision: str) -> tuple[Path, dict]:
    digest = required(env, "IMAGE_DIGEST")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise ValueError("Invalid image digest")
    docker_config = work / "docker"
    docker_config.mkdir()
    docker_env = {**env, "DOCKER_CONFIG": str(docker_config)}
    registry = required(env, "ALIYUN_ACR_REGISTRY")
    namespace = required(env, "ALIYUN_ACR_NAMESPACE")
    write_registry_auth(docker_config, env)
    image = f"{registry}/{namespace}/qs-ai@{digest}"
    pull_image(image, docker_env)
    alias = f"qs-ai:{revision}"
    run("image tag", ["docker", "tag", image, alias], env=docker_env)
    inspected = json.loads(
        run("image inspect", ["docker", "image", "inspect", alias], env=docker_env)
    )[0]
    package = work / "package"
    package.mkdir()
    archive = package / "image.tar.gz"
    export_image(alias, archive, docker_env)
    validator = release_identity_module()
    identity = validator.archive_identity(archive, alias, revision)
    validator.match_image(inspected, identity, revision)
    with archive.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    return package, {
        "revision": revision,
        "image_id": inspected["Id"],
        "image_ref": alias,
        "image_identity": identity,
        "digest": digest,
        "archive_sha256": checksum,
    }


# The receiver runs as the existing SSH user in a new private directory.
# A failed readback leaves only a partial archive for inspection.
TRANSFER_READBACK = """\
import hashlib
import json
import os
from pathlib import Path
import stat
import sys

directory, expected_sha, expected_bytes = sys.argv[1:]
target = Path(directory)
info = target.lstat()
if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
    raise ValueError("Transfer directory must be private")
partial = target / "image.tar.gz.partial"
with os.fdopen(os.open(partial, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
    info = os.fstat(stream.fileno())
    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("Transfer file must be private")
    digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if info.st_size != int(expected_bytes) or digest != expected_sha:
        raise ValueError("Transfer archive readback mismatch")
    os.fsync(stream.fileno())
os.link(partial, target / "image.tar.gz", follow_symlinks=False)
partial.unlink()
for directory in (target, target.parent):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
print(json.dumps({"archive_sha256": digest, "archive_bytes": info.st_size}))
"""


def transfer_archive(
    ssh: list[str],
    scp: list[str],
    host: str,
    user: str,
    release_id: str,
    package: Path,
    manifest: dict,
) -> None:
    archive = package / "image.tar.gz"
    target = f"/opt/qs-ai/incoming-{release_id}"
    run("create private transfer directory", [*ssh, shlex.join(["mkdir", "-m", "700", target])])
    run(
        "transfer image archive",
        [*scp, "-p", str(archive), f"{user}@{host}:{target}/image.tar.gz.partial"],
    )
    expected = {
        "archive_sha256": manifest["archive_sha256"],
        "archive_bytes": archive.stat().st_size,
    }
    command = shlex.join(
        [
            "python3",
            "-I",
            "-B",
            "-",
            target,
            expected["archive_sha256"],
            str(expected["archive_bytes"]),
        ]
    )
    readback = json.loads(
        run("verify transferred image archive", [*ssh, command], input=TRANSFER_READBACK)
    )
    if readback != expected:
        raise RuntimeError("Transfer archive receipt does not match the exported bytes")
    receipt = {
        "version": 1,
        "status": "transferred",
        "transfer_id": release_id,
        "revision": manifest["revision"],
        "registry_digest": manifest["digest"],
        "image_id": manifest["image_id"],
        "config_digest": manifest["image_identity"]["config_sha256"],
        "deployment_verified": False,
        **expected,
    }
    Path("transfer-receipt.json").write_text(json.dumps(receipt, sort_keys=True) + "\n")


def main() -> None:
    os.umask(0o077)
    env = dict(os.environ)
    action = env.get("DEPLOY_OPERATION", "deploy")
    if action not in ("deploy", "rollback", "prepare", "transfer"):
        raise ValueError("Invalid operation")
    config = runtime_config(env) if action in ("deploy", "prepare") else None
    revision = required(env, "DEPLOY_SHA")
    if not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("Invalid commit")
    run_id, attempt = required(env, "GITHUB_RUN_ID"), required(env, "GITHUB_RUN_ATTEMPT")
    if not all(re.fullmatch(r"[0-9]+", part) for part in (run_id, attempt)):
        raise ValueError("Invalid run identifier")
    release_id = f"{revision}-{run_id}-{attempt}"
    with tempfile.TemporaryDirectory(prefix="qs-ai-", dir=env.get("RUNNER_TEMP")) as temporary:
        work = Path(temporary)
        ssh, scp, host, user = ssh_transport(env, work)
        if run("server identity", [*ssh, "hostname -s"]).strip().lower() != "servera":
            raise RuntimeError("SSH target is not serverA")
        if action == "transfer":
            package, manifest = package_image(env, work, revision)
            transfer_archive(ssh, scp, host, user, release_id, package, manifest)
            return
        remote_script = f"/tmp/qs-ai-deploy-{run_id}-{attempt}.py"
        run(
            "upload deployment script",
            [*scp, str(ROOT / "deploy/serverA/deploy.py"), f"{user}@{host}:{remote_script}"],
        )
        remote_retention = remote_script.replace(".py", "-retention.py")
        if action != "prepare":
            run(
                "upload retention script",
                [
                    *scp,
                    str(ROOT / "scripts/cd/image-retention.py"),
                    f"{user}@{host}:{remote_retention}",
                ],
            )
        try:
            if action == "rollback":
                print(remote_operation("rollback", ssh, remote_script, ["rollback"], env), end="")
                record_deployment(ssh)
                return
            package, manifest = package_image(env, work, revision)
            manifest.update(
                schema_policy="require-existing",
                messaging_binding_sha256=messaging_binding_digest(config),
            )
            (package / "manifest.json").write_text(json.dumps(manifest))
            (package / "runtime.json").write_text(json.dumps(config))
            (package / "image.env").write_text(f"QS_AI_IMAGE={manifest['image_ref']}\n")
            shutil.copy(ROOT / "deploy/serverA/compose.yaml", package)
            target = f"/opt/qs-ai/releases/{release_id}"
            run(
                "prepare release directory",
                [
                    *ssh,
                    release_directory_command(target, user),
                ],
            )
            for path in package.iterdir():
                run("upload release", [*scp, str(path), f"{user}@{host}:{target}/{path.name}"])
            # Keep script with the release for local operational recovery.
            run(
                "retain deployment script",
                [
                    *ssh,
                    f"cp {remote_script} {target}/deploy.py && "
                    + (
                        f"cp {remote_retention} {target}/image-retention.py && "
                        if action != "prepare"
                        else ""
                    )
                    + f"chmod 600 {target}/*",
                ],
            )
            # The active schema executor reads target heads before runtime handoff.
            # Pin and preflight the uploaded image before entering that executor.
            print(
                remote_operation(
                    "remote preparation", ssh, remote_script, ["prepare", release_id], env
                ),
                end="",
            )
            if action == "prepare":
                record_preparation(ssh, release_id, package)
                return
            try:
                print(
                    remote_operation("remote deployment", ssh, remote_script, [release_id], env),
                    end="",
                )
            except RuntimeError:
                failure = json.loads(run("failure record", [*ssh, f"cat {target}/failure.json"]))
                print(
                    json.dumps({key: failure.get(key) for key in ("status", "error_type", "phase")})
                )
                raise
            record_deployment(ssh)
        finally:
            run("remove temporary script", [*ssh, f"rm -f {remote_script} {remote_retention}"])


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Our own validation messages contain field/phase names only.
        message = (
            str(error) if isinstance(error, (ValueError, RuntimeError)) else type(error).__name__
        )
        print(f"Release failed: {message}")
        raise SystemExit(1) from None
