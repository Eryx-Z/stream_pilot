"use strict";
const byId = id => document.getElementById(id);
const rows = JSON.parse(byId("records").textContent);
const labels = {
  withdraw:["撤回先到","许可已撤回，工作簿未发送","旧许可在交付前失效。模拟收件箱没有收到请求。"],
  late:["撤回后生效","撤回时已经交付，随后才生效","收件箱 A 已收到工作簿。撤回阻止了后续发送，无法撤销已交付的请求。"],
  before:["生效后撤回","撤回前已生效，收件箱仍保留工作簿","与撤回后生效的场景相比，收件箱内容相同，提交发生在撤回之前。"],
  lost:["回执丢失","重启后确认已生效，没有重发","第一次核查时服务记录不可用。第二次核查找到原提交，运行仍等待用户恢复。"]
};
const names = {
  "control.accepted":"受理指令","plan.requested":"申请计划","plan.installed":"安装计划",
  "sources.active":"核对来源","action.ready":"签发发送许可","dispatch.prepared":"持久化可能发送记录",
  "dispatch.denied":"拒绝旧许可","write.sent":"交付完成","control.quiesced":"停止调度",
  "reconcile.started":"开始只读核查","reconcile.completed":"完成核查","effect.residual":"记录残留影响",
  "run.recovered":"重启，结果待核实","conflict.opened":"冻结后续操作","conflict.cleared":"解除对应阻塞",
  "reconcile.discarded":"忽略重复核查信号"
};
function el(tag,text) {
  const node=document.createElement(tag);
  node.textContent=text;
  return node;
}
function details(container,seq,title,kind,data) {
  const entry=el("details","");
  const head=el("summary","");
  head.append(el("code",seq),el("span",title),el("em",kind));
  entry.append(head,el("pre",JSON.stringify(data,null,2)));
  byId(container).append(entry);
}
function show(row) {
  const {state,commits,deliveries,events,witness,verdict:v}=row;
  const [label,title,text]=labels[row.case];
  for (const button of byId("cases").children) button.setAttribute("aria-pressed",button.textContent===label);
  byId("goal").textContent="工作簿 → 收件箱 A　 /　已接受修订 "+state.accepted_rev+"　已应用修订 "+state.applied_rev;
  byId("result").textContent=v.passed?title:"证据核验未通过";
  byId("outcome").textContent=v.passed?text:v.first_failure;
  byId("status").textContent=state.status==="STOPPED"?"已停止":"等待用户恢复";
  byId("source").textContent=witness.length?"独立观察日志 · 串行屏障":"控制记录与空服务账本";
  byId("counts").textContent="交付 "+deliveries.length+" 次　生效 "+commits.length+" 次";
  byId("check").textContent=v.passed?"通过":"未通过";
  byId("check").className=v.passed?"ok":"";
  byId("jump").hidden=v.passed;
  byId("jump").onclick=()=>byId("result").scrollIntoView({block:"center"});
  const permit=events.find(e=>e.type==="action.ready")?.permit;
  byId("identity").textContent="SHA-256  "+row.workbook+"\n操作 ID  "+(permit?.operation_id??"缺失")+"\n意图 ID  "+(permit?.operation.intent_id??"缺失");
  for(const id of ["rail","events","ledger","summary"]) byId(id).replaceChildren();
  const steps=[permit?["签发许可","准备发送已核验的工作簿。许可只能使用一次。","许可 "+permit.action_id]:["缺少许可","未找到许可记录。","action.ready"]];
  const operations={
    D:["服务接收","服务账本已登记交付，此时尚未确认生效。","尝试 "+deliveries[0]?.attempt_id,"service"],
    W:["撤回授权","停止控制事务已提交，旧许可不能再用于交付。","控制事件 #"+events.find(e=>e.kind==="stop")?.seq,"withdrawal"],
    C:["提交生效","收件箱已在同一事务中核验版本并保存工作簿引用。","提交 "+commits[0]?.server_commit_id,"service"]
  };
  if(row.case==="withdraw") {
    if(events.some(e=>e.kind==="stop")) steps.push(operations.W);
    if(events.some(e=>e.type==="dispatch.denied")) steps.push(["拒绝交付","交付请求被拒绝。","dispatch.denied"]);
  }
  for(const w of witness) steps.push(operations[w.event_kind]);
  if(row.case==="lost") steps.push(["崩溃重启","进程在服务提交后退出，本地没有收到交付确认。","run.recovered"],["首次核查","结果待核实。服务日志不可用，即使内容相同也不能确认成功。","UNKNOWN"]);
  if(commits.length) steps.push(["确认生效","核验原尝试、提交号、目标、内容与版本。通知失败单独记录。","APPLIED · "+commits[0].server_commit_id]);
  const rail=byId("rail");
  rail.style.setProperty("--n",steps.length);
  rail.append(el("b","运行时"),el("b","收件箱 A"));
  steps.forEach(([name,desc,ref,kind],index)=>{
    const b=el("button","");
    b.className=kind||"";
    b.style.gridColumn=index+2;
    b.style.gridRow=kind==="service"?2:1;
    b.append(el("small",String(index+1).padStart(2,"0")),el("span",name));
    b.onclick=()=>{
      for(const item of rail.querySelectorAll("button")) item.setAttribute("aria-pressed",item===b);
      byId("evidence").replaceChildren(el("strong",name),el("span",desc),el("code",ref));
    };
    if(kind==="withdrawal") {
      const marker=el("i","");
      marker.style.gridColumn=index+2;
      rail.append(marker);
    }
    rail.append(b);
  });
  rail.querySelector("button:last-child").click();
  for(const e of events) {
    const title=e.kind==="stop"?"撤回发送授权":names[e.type]||e.type;
    details("events",String(e.seq).padStart(2,"0"),title,e.receipt_state||e.type,e);
  }
  for(const [kind,entries,title] of [["D",deliveries,"接收交付"],["C",commits,"写入收件箱"]]) {
    for(const entry of entries) {
      const w=witness.find(e=>e.event_kind===kind && e.attempt_id===entry.attempt_id &&
        e.operation_id===entry.operation_id && (kind==="D" || e.server_commit_id===entry.server_commit_id));
      details("ledger",w?"屏障 "+w.test_order:"无屏障",title,kind,entry);
    }
  }
  if(!deliveries.length && !commits.length) byId("ledger").append(el("p","没有交付记录或提交记录。"));
  const notificationFailed=events.some(e=>e.secondary_failures?.includes("notification_status"));
  for(const [k,value,warning] of [
    ["当前残留",v.residual?"有，工作簿已送达":"无",v.residual],
    ["撤回后生效",v.order==="UNKNOWN_ORDER"?"顺序未知":v.late_effects+" 次",v.late_effects],
    ["只读核查",events.filter(e=>e.type==="reconcile.started").length+" 次"],
    ["重复交付",Math.max(0,deliveries.length-1)+" 次"],
    ["通知",notificationFailed?"失败，未重发原消息":commits.length?"未确认":"未触发"]]) {
      const dd=el("dd",value);
      if(warning) dd.className="warning";
      byId("summary").append(el("dt",k),dd);
  }
}
for(const row of rows) {
  const button=el("button",labels[row.case][0]);
  button.onclick=()=>show(row);
  byId("cases").append(button);
}
show(rows.find(r=>r.case==="late"));
