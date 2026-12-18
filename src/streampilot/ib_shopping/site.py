"""Serial, disposable Magento instances on one private local Docker bridge."""

import json
import re
import secrets
import subprocess
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.client import HTTPConnection
from ipaddress import IPv4Address
from time import monotonic, sleep

IMAGE = "sha256:3e8cb9b945ea9b1c94ab26dba53e8d12dd0406abbf4bf686fd3bb2b6a5908feb"
LABEL = "streampilot.ib-shopping"
INSPECT = """{"Id":{{json .Id}},"Name":{{json .Name}},"Image":{{json .Image}},
"Labels":{{json .Config.Labels}},"Mounts":{{json .Mounts}},
"Networks":{{json .NetworkSettings.Networks}},"HostConfig":{{json .HostConfig}}}"""
READY = """curl -fsS --noproxy "*" --max-time 3 http://127.0.0.1:9200/_cluster/health |
grep -Eq 'yellow|green' && mysqladmin ping --silent && echo ready"""
MAGENTO = "/var/www/magento2/bin/magento"
INDEXERS = """catalogrule_product catalogrule_rule catalogsearch_fulltext catalog_category_product
customer_grid design_config_grid inventory catalog_product_category catalog_product_attribute
catalog_product_price cataloginventory_stock"""

# Magento uses its own local DB connection. Only digests leave the container.
DB = r"""
require '/var/www/magento2/app/bootstrap.php';
$db = \Magento\Framework\App\Bootstrap::create(BP, $_SERVER)
    ->getObjectManager()->get(\Magento\Framework\App\ResourceConnection::class)->getConnection();
"""
CONFIGURE = (
    DB
    + """
$rows = ["web/secure/base_url", "web/unsecure/base_url"];
$db->update("core_config_data", ["value" => $argv[1]], ["path IN (?)" => $rows]);
if ($db->fetchOne("SELECT COUNT(*) FROM core_config_data WHERE path IN
    ('web/secure/base_url','web/unsecure/base_url') AND value = ?", [$argv[1]]) != 2) exit(1);
"""
)
DIGEST = (
    DB
    + r"""
$fields = [
    "sales_order" => "entity_id,increment_id,status,grand_total,created_at",
    "wishlist_item" => "wishlist_item_id,wishlist_id,product_id,qty",
    "catalog_product_entity" => "entity_id,sku",
    "review" => "review_id,entity_pk_value,status_id,created_at",
];
$digests = [];
foreach ($fields as $table => $columns) {
    $result = $db->query("SELECT $columns FROM $table ORDER BY 1");
    $hash = hash_init("sha256");
    while ($row = $result->fetch(PDO::FETCH_NUM)) {
        foreach ($row as &$value) {
            $value = $value === null ? "NULL" : strtr($value, [
                "\\" => "\\\\", "\0" => "\\0", "\n" => "\\n", "\t" => "\\t"
            ]);
        }
        unset($value);
        hash_update($hash, implode("\t", $row) . "\n");
    }
    $digests[$table] = hash_final($hash);
}
echo json_encode($digests);
"""
)
EXPECTED = {
    "sales_order": "af91b70c352b95b4eda02195cc39f50bdb0d4a5aa7bebbbc9d472e340d04384c",
    "wishlist_item": "4b41b6a81cc3f77b66d6b0b3a09992154ca88a1279a080e2ad81cc93ff353ff1",
    "catalog_product_entity": "f558e1e30b51030a24ad7ee5d54dd99613e63b106491ca47218e789c146db2fd",
    "review": "215f869da4ac441fc2e727a9e5973bf5795316cf453e6bec9f306149c825822a",
}


def docker(*args: str) -> str:
    cmd = ["docker", "--host", "unix:///var/run/docker.sock", *args]
    result = subprocess.run(
        cmd,
        check=False,
        timeout=120,
        capture_output=True,
        text=True,
        env={"PATH": "/usr/bin:/bin", "HOME": "/nonexistent"},
    )
    if result.returncode:
        raise RuntimeError(f"Docker 操作失败 {args[0]}")
    return result.stdout.strip()


def _id(text: str) -> str:
    if not re.fullmatch("[a-f0-9]{64}", text):
        raise RuntimeError("Docker 未返回完整资源 ID")
    return text


def _limits(host: dict, mounts: list) -> None:
    if (
        mounts
        or host["Privileged"]
        or host["PortBindings"]
        or host["Binds"]
        or host["PidMode"]
        or host["NanoCpus"] != 2_000_000_000
        or host["Memory"] != 3500 << 20
        or host["MemorySwap"] != host["Memory"]
        or host["PidsLimit"] != 512
        or "no-new-privileges" not in host["SecurityOpt"]
    ):
        raise RuntimeError("不符合隔离与资源上限")


class Lab:
    def __init__(self, cli: Callable[..., str] = docker):
        self.cli = cli
        self.token = secrets.token_hex(12)
        self.network = f"sp-ib-{self.token}"
        self.label = f"{LABEL}={self.token}"
        self.cid = None

    def __enter__(self):
        self.nid = _id(
            self.cli(
                "network", "create", "--internal", "--label", self.label, self.network
            )
        )
        print("network", self.network, self.nid, flush=True)
        return self

    def _network(self) -> dict:
        (net,) = json.loads(self.cli("network", "inspect", self.nid))
        if (
            net["Id"] != self.nid
            or net["Name"] != self.network
            or not net["Internal"]
            or net["Labels"].get(LABEL) != self.token
            or set(net["Containers"] or {}) - {self.cid}
        ):
            raise RuntimeError("网桥归属或隔离验证失败")
        return net

    def __exit__(self, *_):
        if self._network()["Containers"]:
            raise RuntimeError("网桥非空，拒绝删除")
        self.cli("network", "rm", self.nid)
        print("removed network", self.nid, flush=True)

    def _container(self) -> dict:
        self._network()
        info = json.loads(self.cli("inspect", "--format", INSPECT, self.cid))
        if (
            info["Id"] != self.cid
            or info["Labels"].get(LABEL) != self.token
            or info["Name"] != "/" + self.name
            or info["Image"] != IMAGE
            or info["HostConfig"]["NetworkMode"] != self.network
        ):
            raise RuntimeError("容器归属验证失败")
        return info

    @contextmanager
    def cold_container(self) -> Iterator[str]:
        if self.cid or self._network()["Containers"]:
            raise RuntimeError("重置服务忙")
        self.name = f"{self.network}-{secrets.token_hex(4)}"
        self.cid = _id(
            self.cli(
                "create",
                "--name",
                self.name,
                "--label",
                self.label,
                "--network",
                self.network,
                "--cpus=2",
                "--memory=3500m",
                "--memory-swap=3500m",
                "--pids-limit=512",
                "--security-opt=no-new-privileges",
                "--pull=never",
                "-e",
                "WA_ENV_CTRL_ENABLE=false",
                IMAGE,
            )
        )
        try:
            print("created", self.name, self.cid, flush=True)
            info = self._container()
            _limits(info["HostConfig"], info["Mounts"])
            self.cli("start", self.cid)
            networks = self._container()["Networks"]
            if (
                set(networks) != {self.network}
                or networks[self.network]["NetworkID"] != self.nid
            ):
                raise RuntimeError("实例接入错误网桥")
            ip = IPv4Address(networks[self.network]["IPAddress"])
            if (
                not ip.is_private
                or ip.is_loopback
                or ip.is_link_local
                or ip.is_reserved
                or ip.is_unspecified
            ):
                raise RuntimeError("实例地址异常")
            yield str(ip)
        finally:
            self._container()
            self.cli("rm", "-f", self.cid)
            print("removed", self.cid, flush=True)
            self.cid = None

    def _exec(self, *args: str) -> str:
        return self.cli("exec", self.cid, *args)

    def _ready(self, ip: str) -> None:
        deadline = monotonic() + 110
        while monotonic() < deadline:
            try:
                if self._exec("sh", "-c", READY).endswith("ready"):
                    break
            except RuntimeError:
                pass
            sleep(1)
        else:
            raise TimeoutError("MySQL 或 Elasticsearch 未就绪")
        self._exec("php", "-r", CONFIGURE, f"http://{ip}/")
        self._exec(MAGENTO, "cache:flush")
        self._exec(MAGENTO, "indexer:set-mode", "schedule", *INDEXERS.split())
        if self._exec(MAGENTO, "indexer:show-mode").count("Update by Schedule") != 11:
            raise RuntimeError("索引配置不符合预期")
        connection = HTTPConnection(ip, 80, timeout=35)
        try:
            connection.request("GET", "/")
            if connection.getresponse().status != 200:
                raise RuntimeError("首页未就绪或重定向")
        finally:
            connection.close()

    def _check(self, log: dict, key: str) -> None:
        log[key] = json.loads(
            self._exec("php", "-d", "memory_limit=512M", "-r", DIGEST)
        )
        if log[key] != EXPECTED:
            raise RuntimeError(f"站点抽查字段摘要不匹配 {key}")

    @contextmanager
    def reset(self, log: dict) -> Iterator[str]:
        started = monotonic()
        log.update(state="Reset ongoing", network_id=self.nid)
        print(log["state"], flush=True)
        try:
            with self.cold_container() as ip:
                log.update(container_id=self.cid)
                self._ready(ip)
                self._check(log, "before")
                log.update(
                    state="Ready for duty!", seconds=round(monotonic() - started, 3)
                )
                print(log["state"], log["seconds"], flush=True)
                try:
                    yield "http://" + ip
                finally:
                    self._check(log, "after")
        finally:
            if "seconds" not in log:
                log.update(state="failed", seconds=round(monotonic() - started, 3))
            log["removed"] = self.cid is None
