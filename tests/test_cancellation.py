"""按作业号取消并回收各处副本的语义测试：

* 受理后归并端停止提供分区结果，拒绝新的计算、提交、拉片、补算请求（410）；
* 归并端清掉旧日志切片与已拉回的 Shuffle 分片；
* 只要向 Map 节点发过该作业的切片分配就要清理，即使分配没有应答；
* 节点确认清理后，迟到的切片分配不能让旧切片重新写入（墓碑）；
* 取消不等待掉线节点：掉线节点留在待清理集合，重新上线时补清；
* 按作业号可查仍待清理的节点；各处都清空后才显示回收完成；
* 重复取消沿用原进度。
"""

import pytest

from app.errors import Gone, JobCancelled, ServiceUnavailable
from app.models import AssignSliceRequest


JOB = "job-demo"


def _run_to_pulled(client):
    assert client.post("/api/v1/jobs", json=client._payload).status_code == 200
    assert client.post(f"/api/v1/jobs/{JOB}/map", json={}).status_code == 200
    assert client.post(f"/api/v1/jobs/{JOB}/commit", json={}).status_code == 200
    assert client.post(f"/api/v1/jobs/{JOB}/pull-all", json={}).status_code == 200


def _map_commit(client):
    assert client.post(f"/api/v1/jobs/{JOB}/map", json={}).status_code == 200
    assert client.post(f"/api/v1/jobs/{JOB}/commit", json={}).status_code == 200


def _pull_slice(client, slice_id):
    slots = client.get(f"/api/v1/jobs/{JOB}").json()["slots"]
    for s in slots:
        if s["slice_id"] == slice_id:
            r = client.post(
                f"/api/v1/jobs/{JOB}/shards/{s['slice_id']}/"
                f"{s['partition']}/pull",
                json={},
            )
            assert r.status_code == 200, r.text


@pytest.fixture()
def client(client, job_payload):
    # 复用 conftest 的 client，并记住提交载荷
    client._payload = job_payload
    return client


class _FlakyGateway:
    """在 assign 上模拟“请求已发出但没有应答”的网关。"""

    def __init__(self, inner, fail_node: str):
        self.inner = inner
        self.fail_node = fail_node
        self.attempted = 0

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def assign(self, node_id, req):
        if node_id == self.fail_node:
            self.attempted += 1
            raise ServiceUnavailable(
                f"simulated lost assignment ack from {node_id}"
            )
        return self.inner.assign(node_id, req)


# ---------------------------------------------------------------------------
# 受理即停服：分区结果与所有数据面请求一律 410
# ---------------------------------------------------------------------------
def test_cancelled_job_rejects_all_data_plane_requests(client):
    _run_to_pulled(client)
    resp = client.post(f"/api/v1/jobs/{JOB}/cancel", json={})
    assert resp.status_code == 200
    assert resp.json()["recycled"] is True

    # 归并端停止提供该作业的分区结果
    assert client.get(f"/api/v1/jobs/{JOB}/partitions").status_code == 410
    ov = client.get(f"/api/v1/jobs/{JOB}/partitions/0")
    assert ov.status_code == 410
    assert ov.json()["error"] == "JobCancelled"

    # 拒绝新的计算、提交、拉片和补算请求
    assert client.post(f"/api/v1/jobs/{JOB}/map", json={}).status_code == 410
    assert client.post(f"/api/v1/jobs/{JOB}/commit", json={}).status_code == 410
    assert client.post(f"/api/v1/jobs/{JOB}/pull-all", json={}).status_code == 410
    assert client.post(
        f"/api/v1/jobs/{JOB}/shards/slice-a/0/pull", json={}
    ).status_code == 410
    assert client.post(f"/api/v1/jobs/{JOB}/recover", json={}).status_code == 410
    assert client.post(
        f"/api/v1/jobs/{JOB}/slices/slice-a/reassign",
        json={"target_node_id": "mapnode3"},
    ).status_code == 410
    assert client.get(
        f"/api/v1/jobs/{JOB}/pending-recompute"
    ).status_code == 410


# ---------------------------------------------------------------------------
# 归并端与各 Map 节点的副本全部清空
# ---------------------------------------------------------------------------
def test_cancel_purges_coordinator_and_every_assigned_node(client):
    # 只拉回 slice-a；slice-b 保持未发布，掉线后才需要补算
    assert client.post("/api/v1/jobs", json=client._payload).status_code == 200
    _map_commit(client)
    _pull_slice(client, "slice-a")
    coord = client.coord

    # 让 mapnode2 掉线后触发恢复：slice-b 被重分配到其他健康节点，
    # 于是 mapnode3（或 mapnode1）也收到过该作业的切片分配
    client.post("/api/v1/nodes/mapnode2/fault", json={"online": False})
    rec = client.post(f"/api/v1/jobs/{JOB}/recover", json={}).json()
    targets = {r["target_node"] for r in rec["reassigned"]}
    client.post("/api/v1/nodes/mapnode2/fault", json={"online": True})
    assert targets, "恢复应当产生补算动作"

    assigned = set(coord._job(JOB).assigned_nodes)
    assert "mapnode1" in assigned and "mapnode2" in assigned
    assert assigned.issubset({"mapnode1", "mapnode2", "mapnode3"})

    status = client.post(f"/api/v1/jobs/{JOB}/cancel", json={}).json()

    # 所有收到过分配的节点都确认清理；从未参与的节点不在清单里
    assert status["recycled"] is True
    assert status["state"] == "recycled"
    assert status["coordinator_cleared"] is True
    assert set(status["assigned_nodes"]) == assigned
    assert status["pending_nodes"] == []
    assert set(status["confirmed_nodes"]) == assigned
    assert {n["node_id"]: n["state"] for n in status["nodes"]} == {
        n: "confirmed" for n in assigned
    }

    # 归并端：旧日志切片与已拉回的 Shuffle 分片都被清掉
    job = coord._job(JOB)
    assert job.slices == {}
    assert job.slots == {}

    # Map 节点：该作业的切片与分片全部清空
    for node_id in assigned:
        node = client.nodes[node_id]
        assert node.list_job_attempts(JOB) == []
        assert not [
            k for k in node._current_attempt if k[0] == JOB
        ]
        assert not [k for k in node._attempts if k[0] == JOB]


def test_late_assignment_cannot_rewrite_cleaned_slices(client):
    _run_to_pulled(client)
    client.post(f"/api/v1/jobs/{JOB}/cancel", json={})
    node1 = client.nodes["mapnode1"]

    # 节点确认清理后，迟到的同作业切片分配必须被拒绝，旧切片不会重新写入
    late = AssignSliceRequest(
        job_id=JOB, slice_id="slice-a", attempt=1,
        records=[{"site": "beijing"}], num_partitions=3,
    )
    with pytest.raises(Gone):
        node1.assign(late)
    assert node1.list_job_attempts(JOB) == []

    # 即使节点再次掉线，墓碑仍然生效（先查墓碑再查在线状态）
    node1.set_online(False)
    with pytest.raises(Gone):
        node1.assign(late)
    node1.set_online(True)


# ---------------------------------------------------------------------------
# 发过分配但没有应答的节点也必须清理
# ---------------------------------------------------------------------------
def test_node_with_unacknowledged_assignment_still_cleaned(client):
    # 只拉回 slice-a；slice-b 保持未发布，因此可以显式重分配
    assert client.post("/api/v1/jobs", json=client._payload).status_code == 200
    _map_commit(client)
    _pull_slice(client, "slice-a")
    coord = client.coord

    flaky = _FlakyGateway(coord.gateway, fail_node="mapnode3")
    coord.gateway = flaky

    # 显式把 slice-b 交给 mapnode3：分配请求已发出，但应答丢失（503）
    r = client.post(
        f"/api/v1/jobs/{JOB}/slices/slice-b/reassign",
        json={"target_node_id": "mapnode3"},
    )
    assert r.status_code == 503
    assert flaky.attempted == 1

    # 只要发过分配，mapnode3 就必须进入清理范围——即使没有应答
    assert "mapnode3" in coord._job(JOB).assigned_nodes

    # 恢复网关后执行取消：三个节点都应确认清理
    coord.gateway = flaky.inner
    status = client.post(f"/api/v1/jobs/{JOB}/cancel", json={}).json()
    assert set(status["confirmed_nodes"]) == {
        "mapnode1", "mapnode2", "mapnode3",
    }
    assert status["recycled"] is True
    # mapnode3 上同样立有墓碑，迟到分配被拒
    with pytest.raises(Gone):
        client.nodes["mapnode3"].assign(AssignSliceRequest(
            job_id=JOB, slice_id="slice-b", attempt=9,
            records=[{"site": "x"}], num_partitions=3,
        ))


# ---------------------------------------------------------------------------
# 掉线节点：取消不等待，上线时补清，全部确认后才显示回收完成
# ---------------------------------------------------------------------------
def test_cancel_does_not_wait_for_offline_node_and_cleans_on_resume(client):
    _run_to_pulled(client)

    # mapnode2 掉线期间取消
    client.post("/api/v1/nodes/mapnode2/fault", json={"online": False})
    status = client.post(f"/api/v1/jobs/{JOB}/cancel", json={}).json()

    # 受理立即返回，不等待掉线节点恢复
    assert status["recycled"] is False
    assert status["state"] == "cancelling"
    assert status["coordinator_cleared"] is True
    assert status["pending_nodes"] == ["mapnode2"]
    assert set(status["confirmed_nodes"]) == {"mapnode1"}
    pending = next(n for n in status["nodes"] if n["node_id"] == "mapnode2")
    assert pending["state"] == "pending"
    assert pending["detail"]["error"] == "ServiceUnavailable"

    # 按作业号查询仍待清理的节点
    again = client.get(f"/api/v1/jobs/{JOB}/cleanup").json()
    assert again["pending_nodes"] == ["mapnode2"]
    assert again["recycled"] is False

    # 掉线节点经故障接口重新上线时补清
    client.post("/api/v1/nodes/mapnode2/fault", json={"online": True})
    done = client.get(f"/api/v1/jobs/{JOB}/cleanup").json()
    assert done["recycled"] is True
    assert done["state"] == "recycled"
    assert done["pending_nodes"] == []
    assert set(done["confirmed_nodes"]) == {"mapnode1", "mapnode2"}

    # 各处确实清空：节点上的旧尝试不存在，迟到分配被墓碑拒绝
    node2 = client.nodes["mapnode2"]
    assert node2.list_job_attempts(JOB) == []
    with pytest.raises(Gone):
        node2.assign(AssignSliceRequest(
            job_id=JOB, slice_id="slice-b", attempt=1,
            records=[{"site": "beijing"}], num_partitions=3,
        ))


# ---------------------------------------------------------------------------
# 重复取消沿用原进度
# ---------------------------------------------------------------------------
def test_repeated_cancel_keeps_original_progress(client):
    _run_to_pulled(client)
    client.post("/api/v1/nodes/mapnode2/fault", json={"online": False})

    first = client.post(f"/api/v1/jobs/{JOB}/cancel", json={}).json()
    assert first["pending_nodes"] == ["mapnode2"]

    # 重复取消：沿用原进度，不新建清理任务、不改写已确认集合
    second = client.post(f"/api/v1/jobs/{JOB}/cancel", json={}).json()
    assert second["state"] == "cancelling"
    assert second["pending_nodes"] == ["mapnode2"]
    assert second["confirmed_nodes"] == first["confirmed_nodes"]
    assert second["assigned_nodes"] == first["assigned_nodes"]

    # 节点恢复并补清后，再次取消直接返回回收完成（幂等）
    client.post("/api/v1/nodes/mapnode2/fault", json={"online": True})
    third = client.post(f"/api/v1/jobs/{JOB}/cancel", json={}).json()
    assert third["recycled"] is True
    assert third["state"] == "recycled"
    assert third["pending_nodes"] == []


# ---------------------------------------------------------------------------
# 边界：未知作业 404；取消后的作业号不能重新提交；作业总览带状态
# ---------------------------------------------------------------------------
def test_cancel_unknown_job_is_404(client):
    assert client.post("/api/v1/jobs/ghost/cancel", json={}).status_code == 404
    assert client.get("/api/v1/jobs/ghost/cleanup").status_code == 404


def test_cancelled_job_id_cannot_be_reused(client):
    _run_to_pulled(client)
    client.post(f"/api/v1/jobs/{JOB}/cancel", json={})
    resp = client.post("/api/v1/jobs", json=client._payload)
    assert resp.status_code == 409

    # 作业总览仍可查，但显示已回收且数据面为空
    ov = client.get(f"/api/v1/jobs/{JOB}").json()
    assert ov["state"] == "recycled"
    assert ov["slots"] == []
    assert ov["slices"] == {}


def test_http_gateway_maps_410_to_job_cancelled():
    """HTTP 部署下节点/归并端返回的 410 要翻译成 JobCancelled。"""
    from app.gateway import HttpGateway

    class _Resp:
        status_code = 410

        def json(self):
            return {"error": "JobCancelled", "message": "job gone"}

        @property
        def text(self):
            return '{"error": "JobCancelled"}'

    with pytest.raises(JobCancelled):
        HttpGateway._handle(_Resp())
