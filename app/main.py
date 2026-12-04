"""FastAPI 应用：Redis Cluster 扩槽迁槽双节点演练。

启动（本地）::

    pip install -r requirements.txt
    uvicorn app.main:app --reload --host 0.0.0.0 --port 8000

启动（Docker Compose）::

    docker compose up --build
    # 打开 http://localhost:8000/docs
"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import Body, Depends, FastAPI, Path, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse

from . import __version__
from .config import default_data_dir, seed_on_startup
from .models import (
    AddKeyRequest,
    DeleteSourceRequest,
    FaultRequest,
    Health,
    InventoryEnvelope,
    KeyOperationResult,
    KeyRequest,
    Overview,
    ResetRequest,
    SlotBulkResult,
    SlotSummary,
)
from .services import Drill, DrillError
from .storage import StoreUnavailable

TAGS = [
    {"name": "01-总览", "description": "健康检查、双节点库存概览、槽位清单"},
    {"name": "02-同点清点", "description": "每槽三份名单：只在源端 / 只在目标端 / 两边都有；待查槽位"},
    {"name": "03-迁槽步骤", "description": "复制与删源分步操作；目标端有键才能删源"},
    {"name": "04-演练数据与故障", "description": "样例数据重置/补键、待查故障注入、审计事件"},
]


def get_drill(request: Request) -> Drill:
    drill = getattr(request.app.state, "drill", None)
    if drill is None:  # pragma: no cover - lifespan 中必然初始化
        raise RuntimeError("Drill not initialized")
    return drill


def create_app(drill: Drill | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        owned = app.state.drill is None
        if owned:
            app.state.drill = Drill(default_data_dir())
        if seed_on_startup():
            app.state.drill.seed_if_empty()
        try:
            yield
        finally:
            if owned:
                app.state.drill.close()

    app = FastAPI(
        title="Redis Cluster 扩槽迁槽双节点演练",
        version=__version__,
        description=(
            "两个逻辑节点 **node-a（源）** 与 **node-b（目标）** 各用一个 SQLite 库存"
            "存放已归槽的样例键。迁槽分两步：\n\n"
            "1. `POST /api/migration/replicate` 复制键到目标端（**不删源**，可重复）；\n"
            "2. `POST /api/migration/delete-source` 删源，**目标端没有该键时返回 409 并拒绝**。\n\n"
            "清点 `GET /api/inventory` 在同一时点给出每槽的三份名单："
            "`source_only`（只在源端/还没复制）、`both`（已复制仍留源）、"
            "`target_only`（已删源/归目标）。无法核实的槽返回 `status=pending_check`，"
            "名单为 `null`，其余槽照常返回。\n\n"
            "建议按首页 `/` 的 curl 流程或 `scripts/smoke.sh` 试跑。"
        ),
        openapi_tags=TAGS,
        lifespan=lifespan,
    )
    app.state.drill = drill

    # ------------------------------------------------------------- error handlers
    @app.exception_handler(DrillError)
    async def _handle_drill_error(_request: Request, exc: DrillError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": exc.code, "message": exc.message, **exc.extra},
        )

    @app.exception_handler(StoreUnavailable)
    async def _handle_store_unavailable(_request: Request, exc: StoreUnavailable) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content={
                "error": "store_unavailable",
                "message": str(exc),
                "node": exc.node,
                "slot": exc.slot,
            },
        )

    # -------------------------------------------------------------------- meta
    @app.get("/health", response_model=Health, tags=["01-总览"], summary="健康检查")
    def health(drill: Drill = Depends(get_drill)) -> Health:
        return drill.health()

    @app.get("/api/overview", response_model=Overview, tags=["01-总览"], summary="双节点与迁槽总览")
    def overview(drill: Drill = Depends(get_drill)) -> Overview:
        return drill.overview()

    @app.get(
        "/api/slots",
        response_model=list[SlotSummary],
        tags=["01-总览"],
        summary="全部已跟踪槽位的阶段与计数",
    )
    def list_slots(drill: Drill = Depends(get_drill)) -> list[SlotSummary]:
        return drill.slot_summaries()

    @app.get(
        "/api/slots/{slot}",
        tags=["01-总览"],
        summary="单个槽位详情（阶段、计数、台账登记）",
    )
    def slot_detail(
        slot: int = Path(..., ge=0, le=16383), drill: Drill = Depends(get_drill)
    ) -> dict:
        summaries = {s.slot: s for s in drill.slot_summaries()}
        if slot not in summaries:
            # 允许查询任意合法槽（即使没有样例键）：补一个空槽摘要
            from .models import SlotSummary as _SS

            summary = _SS(
                slot=slot, phase="empty", status="ok",
                source_total=0, target_total=0,
            )
        else:
            summary = summaries[slot]
        return {"slot": slot, "summary": summary.model_dump(), "registry": drill.control.get_slot(slot)}

    @app.get("/api/keys", tags=["01-总览"], summary="直接查看某节点 SQLite 库存中的键")
    def list_keys(
        node: str = Query(..., pattern="^node-[ab]$", description="node-a=源节点，node-b=目标节点"),
        slot: int | None = Query(default=None, ge=0, le=16383),
        key: str | None = Query(default=None, max_length=512),
        drill: Drill = Depends(get_drill),
    ) -> dict:
        rows = drill.list_keys(node, slot=slot, key=key)
        return {"node": node, "count": len(rows), "keys": rows}

    @app.get(
        "/api/audit/events",
        tags=["04-演练数据与故障"],
        summary="迁槽/故障操作审计流水（最新在前）",
    )
    def audit_events(
        slot: int | None = Query(default=None, ge=0, le=16383),
        key: str | None = Query(default=None),
        limit: int = Query(default=200, ge=1, le=1000),
        drill: Drill = Depends(get_drill),
    ) -> dict:
        events = drill.list_events(slot=slot, key=key, limit=limit)
        return {"count": len(events), "events": events}

    # --------------------------------------------------------------- inventory
    @app.get(
        "/api/inventory",
        response_model=InventoryEnvelope,
        tags=["02-同点清点"],
        summary="同点清点全部已跟踪槽（三份名单）",
    )
    def inventory_all(
        slot: int | None = Query(default=None, ge=0, le=16383, description="可选：只清点指定槽"),
        drill: Drill = Depends(get_drill),
    ) -> InventoryEnvelope:
        return drill.inventory(slot=slot)

    @app.get(
        "/api/inventory/slots/{slot}",
        response_model=InventoryEnvelope,
        tags=["02-同点清点"],
        summary="同点清点单个槽（三份名单 + 待查标记）",
    )
    def inventory_slot(
        slot: int = Path(..., ge=0, le=16383), drill: Drill = Depends(get_drill)
    ) -> InventoryEnvelope:
        return drill.inventory(slot=slot)

    # -------------------------------------------------------------- migration
    @app.post(
        "/api/migration/replicate",
        response_model=KeyOperationResult,
        tags=["03-迁槽步骤"],
        summary="步骤一：复制键 源 node-a → 目标 node-b（不删源）",
    )
    def replicate_key(payload: KeyRequest, drill: Drill = Depends(get_drill)) -> KeyOperationResult:
        return drill.replicate_key(payload.key)

    @app.post(
        "/api/migration/delete-source",
        response_model=KeyOperationResult,
        tags=["03-迁槽步骤"],
        summary="步骤二：删除源键（目标端无键则 409 拒绝）",
    )
    def delete_source_key(
        payload: DeleteSourceRequest, drill: Drill = Depends(get_drill)
    ) -> KeyOperationResult:
        return drill.delete_source_key(payload.key, require_value_match=payload.require_value_match)

    @app.post(
        "/api/slots/{slot}/replicate",
        response_model=SlotBulkResult,
        tags=["03-迁槽步骤"],
        summary="整槽步骤一：复制该槽源端全部键（逐键提交，不阻塞清点/他槽迁移/复位）",
        description=(
            "逐键复制、键间释放全局锁：复制大槽期间，清点、其他槽的迁移步骤与"
            "演练复位都可正常完成。复制期间同槽键被改写的，按写入后的值收敛——"
            "返回成功时，源端仍有的每个键在目标端都有同值副本。"
            "若复制期间发生复位，本次复制以 `409 replication_interrupted` 报中断，"
            "复位后不会再写入库存或台账。"
        ),
    )
    def replicate_slot(
        slot: int = Path(..., ge=0, le=16383), drill: Drill = Depends(get_drill)
    ) -> SlotBulkResult:
        return drill.replicate_slot(slot)

    @app.post(
        "/api/slots/{slot}/delete-source",
        response_model=SlotBulkResult,
        tags=["03-迁槽步骤"],
        summary="整槽步骤二：逐键守卫删源，未复制的键列入 blocked",
    )
    def delete_source_slot(
        slot: int = Path(..., ge=0, le=16383), drill: Drill = Depends(get_drill)
    ) -> SlotBulkResult:
        return drill.delete_source_slot(slot)

    # ----------------------------------------------------------- drill controls
    @app.post(
        "/api/drill/reset",
        tags=["04-演练数据与故障"],
        summary="清空并重新灌入样例数据（演练复位；进行中的整槽复制将报中断）",
    )
    def reset_drill(
        payload: ResetRequest | None = Body(default=None),
        drill: Drill = Depends(get_drill),
    ) -> dict:
        reseed = True if payload is None else payload.reseed
        return drill.reset(reseed=reseed)

    @app.post("/api/drill/seed", tags=["04-演练数据与故障"], summary="幂等补齐样例键")
    def seed_drill(drill: Drill = Depends(get_drill)) -> dict:
        return drill.seed()

    @app.post(
        "/api/drill/keys",
        tags=["04-演练数据与故障"],
        summary="向某节点库存补一个自定义样例键（自动算槽并登记）",
    )
    def add_key(payload: AddKeyRequest, drill: Drill = Depends(get_drill)) -> dict:
        return drill.add_key(payload.key, payload.value, node=payload.node)

    @app.get("/api/drill/faults", tags=["04-演练数据与故障"], summary="查看当前故障注入")
    def get_faults(drill: Drill = Depends(get_drill)) -> dict:
        return drill.fault_state()

    @app.post(
        "/api/drill/faults",
        tags=["04-演练数据与故障"],
        summary="注入/解除“库存无法核实”故障（用于产生待查槽）",
    )
    def apply_fault(payload: FaultRequest, drill: Drill = Depends(get_drill)) -> dict:
        return drill.apply_fault(
            scope=payload.scope,
            mode=payload.mode,
            slot=payload.slot,
            node=payload.node,
            reason=payload.reason,
        )

    @app.delete(
        "/api/drill/faults",
        tags=["04-演练数据与故障"],
        summary="解除全部故障注入",
    )
    def clear_all_faults(drill: Drill = Depends(get_drill)) -> dict:
        return drill.apply_fault(scope="node", mode="clear")

    # -------------------------------------------------------------------- index
    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def index() -> HTMLResponse:
        return HTMLResponse(_INDEX_HTML)

    return app


# 模块级应用：`uvicorn app.main:app`
app = create_app()

_INDEX_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>Redis Cluster 扩槽迁槽双节点演练</title>
<style>
  :root { --bg:#0f172a; --card:#1e293b; --line:#334155; --txt:#e2e8f0; --muted:#94a3b8;
          --src:#f59e0b; --both:#38bdf8; --tgt:#34d399; --warn:#f87171; --ok:#22c55e; }
  * { box-sizing: border-box; }
  body { margin:0; font-family: -apple-system,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif;
         background:var(--bg); color:var(--txt); line-height:1.55; }
  header { padding:20px 28px; border-bottom:1px solid var(--line); display:flex; flex-wrap:wrap;
           align-items:center; gap:14px; }
  header h1 { font-size:20px; margin:0; }
  header a, header button, .btn { color:#0b1220; background:#e2e8f0; border:0; border-radius:8px;
           padding:7px 14px; font-size:13px; text-decoration:none; cursor:pointer; font-weight:600; }
  header a.primary { background:#38bdf8; }
  .wrap { padding:22px 28px 60px; max-width:1280px; margin:0 auto; }
  .cards { display:grid; grid-template-columns:repeat(auto-fit,minmax(220px,1fr)); gap:12px; margin-bottom:22px; }
  .card { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:14px 16px; }
  .card .k { color:var(--muted); font-size:12px; }
  .card .v { font-size:22px; font-weight:700; margin-top:2px; }
  .toolbar { display:flex; flex-wrap:wrap; gap:10px; margin:18px 0; }
  button.act { background:#334155; color:var(--txt); border:1px solid var(--line); }
  button.act.danger { background:#7f1d1d; border-color:#991b1b; }
  h2 { font-size:16px; margin:26px 0 10px; }
  pre { background:#020617; border:1px solid var(--line); border-radius:10px; padding:12px 14px;
        overflow-x:auto; font-size:12.5px; color:#cbd5e1; }
  .slot { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:14px; margin-bottom:14px; }
  .slot-head { display:flex; flex-wrap:wrap; align-items:center; gap:10px; margin-bottom:10px; }
  .slot-id { font-weight:700; font-size:15px; }
  .badge { font-size:11px; padding:2px 9px; border-radius:999px; border:1px solid var(--line); color:var(--muted); }
  .badge.ok { color:#052e16; background:var(--ok); border-color:var(--ok); }
  .badge.pending { color:#450a0a; background:var(--warn); border-color:var(--warn); }
  .badge.phase-source_owned { background:#422006; color:#fcd34d; border-color:#a16207; }
  .badge.phase-migrating { background:#0c4a6e; color:#bae6fd; border-color:#0369a1; }
  .badge.phase-target_owned { background:#052e16; color:#86efac; border-color:#166534; }
  .lists { display:grid; grid-template-columns:repeat(3,1fr); gap:10px; }
  @media (max-width:900px){ .lists { grid-template-columns:1fr; } }
  .col { border:1px solid var(--line); border-radius:10px; padding:10px; min-height:90px; background:#0b1220; }
  .col h3 { margin:0 0 8px; font-size:12.5px; display:flex; justify-content:space-between; }
  .col.src h3 { color:var(--src);} .col.both h3 { color:var(--both);} .col.tgt h3 { color:var(--tgt);}
  .key { font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:12px; padding:3px 7px;
         border-radius:6px; background:#1e293b; margin-bottom:5px; word-break:break-all; }
  .empty { color:var(--muted); font-size:12px; }
  .pending-box { border:1px dashed var(--warn); border-radius:10px; padding:12px; color:#fecaca;
                 background:#450a0a55; font-size:13px; }
  .toast { position:fixed; right:18px; bottom:18px; background:#020617; border:1px solid var(--line);
           padding:10px 16px; border-radius:10px; font-size:13px; opacity:0; transition:opacity .2s; max-width:420px;}
  .toast.show { opacity:1; }
  code { color:#7dd3fc; }
</style>
</head>
<body>
<header>
  <h1>Redis Cluster 扩槽迁槽 · 双节点演练</h1>
  <a class="primary" href="/docs" target="_blank">/docs 交互式试跑</a>
  <a href="/redoc" target="_blank">ReDoc</a>
  <a href="/health" target="_blank">/health</a>
  <span style="flex:1"></span>
  <button class="btn" onclick="loadAll()">刷新清点</button>
  <button class="btn" onclick="resetDrill()">重置样例数据</button>
</header>
<div class="wrap">
  <div class="cards" id="cards"><div class="card"><div class="k">加载中…</div></div></div>

  <h2>推荐试跑流程（以 hash-tag 键 <code>order:{batch-001}:meta</code> 所在槽 4877 为例）</h2>
  <pre># 1) 复位并查看槽位
curl -s -X POST http://localhost:8000/api/drill/reset
curl -s http://localhost:8000/api/slots | python3 -m json.tool

# 2) 清点槽 4877：初始 4 个键都应在 source_only（只在 node-a）
curl -s http://localhost:8000/api/inventory/slots/4877 | python3 -m json.tool

# 3) 步骤一：复制一个键到 node-b（源端仍保留 → 之后应出现在 both）
curl -s -X POST http://localhost:8000/api/migration/replicate \
  -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:meta"}'

# 4) 守卫验证：目标端没有的键，删源必须被 409 拒绝
curl -s -i -X POST http://localhost:8000/api/migration/delete-source \
  -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:items"}'

# 5) 步骤二：目标已有该键，删源成功 → 该键进入 target_only
curl -s -X POST http://localhost:8000/api/migration/delete-source \
  -H 'Content-Type: application/json' \
  -d '{"key":"order:{batch-001}:meta"}'

# 6) 整槽迁移：先整槽复制，再整槽删源（未复制的键进 blocked）
curl -s -X POST http://localhost:8000/api/slots/4877/replicate
curl -s -X POST http://localhost:8000/api/slots/4877/delete-source

# 7) 待查演练：把槽 4877 注入“无法核实”，清点时该槽标 pending_check，其余槽照常
curl -s -X POST http://localhost:8000/api/drill/faults -H 'Content-Type: application/json' \
  -d '{"scope":"slot","slot":4877,"node":"node-b","mode":"block_read"}'
curl -s http://localhost:8000/api/inventory | python3 -m json.tool
curl -s -X DELETE http://localhost:8000/api/drill/faults</pre>

  <div class="toolbar">
    <button class="act" onclick="faultSlot(4877,'block_read')">注入槽 4877 待查</button>
    <button class="act" onclick="clearFaults()">解除全部故障</button>
    <button class="act danger" onclick="resetDrill()">重置演练</button>
  </div>

  <h2>同点清点结果（三份名单来自同一快照）</h2>
  <div id="slots">加载中…</div>
</div>
<div class="toast" id="toast"></div>

<script>
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function toast(msg, ok=true){ const t=document.getElementById('toast'); t.textContent=msg;
  t.style.borderColor = ok ? '#22c55e' : '#f87171'; t.classList.add('show');
  clearTimeout(t._h); t._h=setTimeout(()=>t.classList.remove('show'), 3200); }
async function api(path, opts){ const r=await fetch(path, opts); let body=null;
  try{ body=await r.json(); }catch(e){}
  if(!r.ok){ throw new Error((body&&(body.message||body.error))||('HTTP '+r.status)); }
  return body; }

function keyList(items){ if(items===null||items===undefined) return '<div class="empty">— 待查，名单不可用 —</div>';
  if(!items.length) return '<div class="empty">（无）</div>';
  return items.map(k=>`<div class="key" title="${esc(k.value_sha256)}">${esc(k.key)}</div>`).join(''); }

function renderCards(ov){
  const na=ov.nodes['node-a'], nb=ov.nodes['node-b'];
  document.getElementById('cards').innerHTML = `
    <div class="card"><div class="k">快照版本 / 跟踪槽</div><div class="v">v${ov.cluster_version} · ${ov.tracked_slot_count}</div></div>
    <div class="card"><div class="k">源节点 node-a（${esc(na.role)}）键数 / 槽数</div><div class="v" style="color:var(--src)">${na.key_count} / ${na.slot_count}</div></div>
    <div class="card"><div class="k">目标节点 node-b（${esc(nb.role)}）键数 / 槽数</div><div class="v" style="color:var(--tgt)">${nb.key_count} / ${nb.slot_count}</div></div>
    <div class="card"><div class="k">活动故障 / 状态</div><div class="v" style="color:${ov.active_faults.length?'var(--warn)':'var(--ok)'}">${ov.active_faults.length} 个 · ${ov.active_faults.length?'待查中':'正常'}</div></div>`;
}

function renderInventory(inv){
  const host=document.getElementById('slots');
  host.innerHTML = inv.slots.map(s=>{
    if(s.status==='pending_check'){
      return `<div class="slot"><div class="slot-head">
        <span class="slot-id">槽 ${s.slot}</span>
        <span class="badge pending">待查 pending_check</span>
        <span class="badge">${esc(s.reason||'无法核实')}</span></div>
        <div class="pending-box">该槽库存暂时无法核实，按演练规则不返回可能失真的三份名单（null）。其余槽位不受影响。</div>
        <div class="toolbar" style="margin-bottom:0">
          <button class="act" onclick="clearFaults();loadAll()">解除故障并刷新</button>
        </div></div>`;
    }
    const c=s.counts;
    return `<div class="slot"><div class="slot-head">
      <span class="slot-id">槽 ${s.slot}</span>
      <span class="badge ok">已核实</span>
      <span class="badge phase-${s.phase}">${s.phase}</span>
      <span class="badge">源 ${c.source_total} · 目标 ${c.target_total}</span>
      <span style="flex:1"></span>
      <button class="act" onclick="replicateSlot(${s.slot})">整槽复制</button>
      <button class="act" onclick="deleteSlot(${s.slot})">整槽删源（带守卫）</button>
    </div>
    <div class="lists">
      <div class="col src"><h3><span>只在源端 source_only</span><span>${c.source_only}</span></h3>${keyList(s.source_only)}</div>
      <div class="col both"><h3><span>两边都有 both（已复制未删源）</span><span>${c.both}</span></h3>${keyList(s.both)}</div>
      <div class="col tgt"><h3><span>只在目标端 target_only</span><span>${c.target_only}</span></h3>${keyList(s.target_only)}</div>
    </div></div>`;
  }).join('') || '<div class="empty">暂无已跟踪槽位，请先重置数据。</div>';
  window._lastSnap = inv;
}

async function loadAll(silent=false){
  try{
    const [ov, inv] = await Promise.all([api('/api/overview'), api('/api/inventory')]);
    renderCards(ov); renderInventory(inv);
    if(!silent) toast(`快照 ${inv.snapshot_id} @ v${inv.cluster_version} 已加载（${inv.tracked_slot_count} 槽）`);
  }catch(e){ if(!silent) toast('加载失败：'+e.message, false); }
}
async function resetDrill(){
  if(!confirm('确定清空两个节点库存并重新灌入样例数据？')) return;
  try{ await api('/api/drill/reset',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'});
    toast('演练数据已重置'); await loadAll(); }catch(e){ toast('重置失败：'+e.message,false); }
}
async function faultSlot(slot, mode){
  try{ await api('/api/drill/faults',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({scope:'slot',slot,node:'node-b',mode})});
    toast(`槽 ${slot} 已标记为无法核实`); await loadAll(); }catch(e){ toast(e.message,false); }
}
async function clearFaults(){
  try{ await api('/api/drill/faults',{method:'DELETE'}); toast('故障已全部解除'); await loadAll(); }
  catch(e){ toast(e.message,false); }
}
async function replicateSlot(slot){
  try{ const r=await api(`/api/slots/${slot}/replicate`,{method:'POST'});
    toast(`槽 ${slot} 复制完成：${r.attempted} 键（源端均保留）`); await loadAll(); }
  catch(e){ toast('复制失败：'+e.message,false); }
}
async function deleteSlot(slot){
  try{ const r=await api(`/api/slots/${slot}/delete-source`,{method:'POST'});
    toast(`槽 ${slot} 删源：删除 ${r.succeeded.length}，守卫拦截 ${r.blocked.length}`); await loadAll(); }
  catch(e){ toast('删源失败：'+e.message,false); }
}
loadAll();
setInterval(()=>{ if(!document.hidden) loadAll(true); }, 15000);
</script>
</body>
</html>
"""
