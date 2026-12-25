// Monarch pipeline dashboard — read-only. Zero deps. node server.js [port]
const http=require('http'),fs=require('fs'),path=require('path'),cp=require('child_process');
const HOME=process.env.HOME, REPO=path.join(HOME,'Workspaces/mad-polaris/monarch-persistence');
const PIPE=path.join(REPO,'.pipeline'), EARS=path.join(HOME,'Workspaces/mad-polaris/knowledge_base/monarch/slice_specs');
const PORT=+(process.argv[2]||8737);
const read=(p,d)=>{try{return fs.readFileSync(p,'utf8')}catch{return d}};
const jsonl=p=>read(p,'').split('\n').filter(Boolean).map(l=>{try{return JSON.parse(l)}catch{return null}}).filter(Boolean);
function earsStats(){const out={};let dirs=[];try{dirs=fs.readdirSync(EARS)}catch{}
 for(const d of dirs){const dir=path.join(EARS,d);if(!fs.statSync(dir).isDirectory())continue;
  const files=fs.readdirSync(dir).filter(f=>f.endsWith('.ears')&&!f.endsWith('.zh.ears'));
  let lines=0,rules=0,ax=0,rej=0,emit=0;
  for(const f of files){const t=read(path.join(dir,f),'');lines+=t.split('\n').length;
   for(const l of t.split('\n')){const m=l.match(/^\s*\[([A-Z][A-Z0-9_-]*)\]/);if(m){if(m[1].startsWith('AX-'))ax++;else rules++}
    if(/SHALL reject/.test(l))rej++;if(/SHALL emit/.test(l))emit++}}
  out[d]={files:files.length,lines,rules,axioms:ax,reject:rej,emit}}
 return out}
function gitStatus(){try{return cp.execSync('git status --short',{cwd:REPO,timeout:5000}).toString().trim().split('\n').filter(Boolean)}catch{return[]}}
function recentFiles(){try{return cp.execSync(`find src -type f -mmin -30 -print0 | xargs -0 ls -lt 2>/dev/null | head -15`,{cwd:REPO,timeout:5000}).toString().trim().split('\n').filter(Boolean)}catch{return[]}}
function procs(){try{const all=cp.execSync(`ps -ww -o pid,ppid,command`,{timeout:5000}).toString().trim().split('\n').slice(1).map(l=>{const m=l.trim().match(/^(\d+)\s+(\d+)\s+(.*)$/);return m?{pid:+m[1],ppid:+m[2],cmd:m[3]}:null}).filter(Boolean);const roots=all.filter(x=>/agy --conversation=/.test(x.cmd));const root=roots[0];const keep=new Set();roots.forEach(r=>{keep.add(r.pid)});const seed=-1;let grew=true;while(grew){grew=false;for(const x of all)if(keep.has(x.ppid)&&!keep.has(x.pid)){keep.add(x.pid);grew=true}}return all.filter(x=>keep.has(x.pid)&&!x.cmd.includes('ps -ww')).map(x=>x.pid+' '+x.ppid+' '+x.cmd.replace(/\s+/g,' ').slice(0,160))}catch{return[]}}
function dedupeAuditUsage(audit){
 const seen={};
 const keys=['input_tokens','output_tokens','cache_read_tokens','thinking_tokens','total_tokens'];
 return audit.map(a=>{
  if(!a||!a.usage||!a.conversation_id)return a;
  if(a.usage_is_delta===true){
   if(a.cumulative_usage){seen[a.conversation_id]={...a.cumulative_usage}}
   return a;
  }
  const pv=seen[a.conversation_id]||{};
  const raw={...a.usage};
  const delta={...a.usage};
  const next={...pv};
  for(const k of keys){
   if(typeof raw[k]==='number'){
    const prevVal=typeof pv[k]==='number'?pv[k]:0;
    delta[k]=Math.max(0,raw[k]-prevVal);
    next[k]=Math.max(raw[k],prevVal);
   }
  }
  seen[a.conversation_id]=next;
  return {...a,usage:delta,usage_is_delta:true,cumulative_usage:next};
 });
}
// Driver （主控） + sidecar （边车/流程升级） session cost, read from agy
// conversation DBs: gen_metadata protobuf wire format, usage at field 1.4
// (2=input uncached, 3=output, 5=cache_read, 9=thinking; audit total=input+output),
// dated by last_step_index (field 1.20 kv) -> steps.metadata field 1 timestamp,
// bucketed by Asia/Shanghai calendar date. Active DBs are copied (db+wal+shm)
// to a temp file before reading; results cached on db/wal mtime+size.
const CONV_DIR=path.join(HOME,'.gemini/antigravity-cli/conversations');
const KNOWN_SESSIONS=[
 {id:'fe70b063-bf7d-4a9f-8ad7-17ea9daeca91',kind:'driver',label:'Monarch Pipeline Kit Analysis'},
 {id:'97074740-d001-4933-affa-d8570df98c8f',kind:'driver',label:'Wave 2b2 启动（当前主控）'},
 {id:'6869b568-15f6-4462-b40e-7d7d85f25c54',kind:'sidecar',label:'specify-state-complexity-simplification-by-statechart-and-z3'},
];
function pbFields(buf){
 const out=[];let i=0;
 const varint=()=>{let r=0n,s=0n;while(i<buf.length){const x=buf[i++];r|=BigInt(x&127)<<s;if(!(x&128))return r;s+=7n}return r};
 while(i<buf.length){
  const tag=Number(varint()),fn=tag>>3,wt=tag&7;
  if(wt===0)out.push([fn,wt,varint()]);
  else if(wt===2){const ln=Number(varint());out.push([fn,wt,buf.subarray(i,i+ln)]);i+=ln}
  else if(wt===1){out.push([fn,wt,buf.subarray(i,i+8)]);i+=8}
  else if(wt===5){out.push([fn,wt,buf.subarray(i,i+4)]);i+=4}
  else break;
 }
 return out;
}
function genUsage(data){
 let usage=null,lastStep=null;
 for(const[fn,wt,v]of pbFields(data)){
  if(fn!==1||wt!==2)continue;
  for(const[a,b,c]of pbFields(v)){
   if(a===4&&b===2){usage={};for(const[x,y,z]of pbFields(c))if(y===0)usage[x]=Number(z)}
   else if(a===20&&b===2){
    const kv={};for(const[x,y,z]of pbFields(c))if(y===2)kv[x]=z.toString('utf8');
    if(kv[1]==='last_step_index')lastStep=parseInt(kv[2],10);
   }
  }
 }
 return{usage,lastStep};
}
function stepTs(meta){
 for(const[fn,wt,v]of pbFields(meta)){
  if(fn===1&&wt===2){for(const[a,b,c]of pbFields(v))if(a===1&&b===0)return Number(c)}
 }
 return null;
}
const cstDate=ts=>new Date(ts*1000+8*3600*1000).toISOString().slice(0,10);
let driverCache={key:'',value:null};
function sessionCost(id){
 const src=path.join(CONV_DIR,id+'.db');
 const tmp=path.join(require('os').tmpdir(),'dash-conv-'+id.slice(0,8)+'.db');
 for(const suf of['','-wal','-shm']){
  try{fs.copyFileSync(src+suf,tmp+suf)}catch{try{fs.unlinkSync(tmp+suf)}catch{}}
 }
 const q=sql=>cp.execSync(`sqlite3 -json ${JSON.stringify(tmp)} ${JSON.stringify(sql)}`,{timeout:20000,maxBuffer:64*1024*1024}).toString();
 const ts={};
 for(const r of JSON.parse(q('select idx,hex(substr(metadata,1,64)) h from steps'))){
  if(r.h){const t=stepTs(Buffer.from(r.h,'hex'));if(t)ts[r.idx]=t}
 }
 const byDate={};
 for(const r of JSON.parse(q('select idx,hex(data) h from gen_metadata'))){
  const{usage,lastStep}=genUsage(Buffer.from(r.h,'hex'));
  if(!usage)continue;
  const t=lastStep!=null?ts[lastStep]:null;
  const d=t?cstDate(t):'unknown';
  const a=byDate[d]||(byDate[d]={date:d,gens:0,input:0,output:0,cacheRead:0,thinking:0,total:0});
  a.gens++;a.input+=usage[2]||0;a.output+=usage[3]||0;a.cacheRead+=usage[5]||0;a.thinking+=usage[9]||0;
  a.total=a.input+a.output;
 }
 const allTs=Object.values(ts).sort((a,b)=>a-b);
 // Driver cycle time: active minutes = sum of inter-step gaps capped at
 // 300s each. First-to-last span includes idle/sleep/human wait and is not
 // comparable to slice cycle (sum of audit elapsed_sec); capped gaps are.
 let activeSec=0;for(let i=1;i<allTs.length;i++)activeSec+=Math.min(allTs[i]-allTs[i-1],300);
 return {byDate:Object.values(byDate).sort((x,y)=>x.date<y.date?-1:1),
  firstTs:allTs[0]||null,lastTs:allTs[allTs.length-1]||null,
  spanMin:allTs.length?Math.round((allTs[allTs.length-1]-allTs[0])/60):0,
  activeMin:Math.round(activeSec/60)};
}
function liveSessions(){
 // Current driver: agy --conversation=<id> (interactive tty).
 // Current sidecar: interactive agy without --conversation; its open
 // conversation DB is found via lsof. Worker agy runs have no tty.
 const found=[];
 try{
  const lines=cp.execSync('ps -ww -o pid,tty,command',{timeout:5000}).toString().split('\n').slice(1);
  for(const l of lines){
   const m=l.trim().match(/^(\d+)\s+(\S+)\s+(.*agy.*)$/);if(!m)continue;
   const pid=+m[1],tty=m[2],cmd=m[3];
   if(tty==='??'||/--hub|--no-server/.test(cmd))continue;
   const cm=cmd.match(/--conversation=([0-9a-f-]{36})/);
   if(cm)found.push({id:cm[1],kind:'driver',pid});
   else if(/(^|\/)agy(\s|$)/.test(cmd)){
    try{
     const ls=cp.execSync(`lsof -p ${pid} 2>/dev/null | grep -oE '(conversations|brain)/[0-9a-f-]{36}' | head -1`,{timeout:5000}).toString();
     const im=ls.match(/(?:conversations|brain)\/([0-9a-f-]{36})/);
     if(im)found.push({id:im[1],kind:'sidecar',pid});
    }catch{}
   }
  }
 }catch{}
 return found;
}
function driverSessions(){
 const live=liveSessions();
 const byId=new Map();
 for(const s of KNOWN_SESSIONS)byId.set(s.id,{...s});
 for(const s of live){
  const prev=byId.get(s.id);
  byId.set(s.id,{id:s.id,kind:s.kind,pid:s.pid,label:prev?prev.label:(s.kind==='driver'?'当前主控':'当前边车')});
 }
 const sessions=[...byId.values()];
 const key=sessions.map(s=>{
  const p=path.join(CONV_DIR,s.id+'.db');
  const st=f=>{try{const x=fs.statSync(f);return x.mtimeMs+':'+x.size}catch{return '-'}};
  return s.id+s.kind+(s.pid||'')+st(p)+st(p+'-wal');
 }).join('|');
 if(driverCache.key===key&&driverCache.value)return driverCache.value;
 const value=sessions.map(s=>{
  let sc={byDate:[],firstTs:null,lastTs:null,spanMin:0,activeMin:0},error=null;
  try{sc=sessionCost(s.id)}catch(e){error=String(e.message||e).slice(0,160)}
  return{...s,...sc,error};
 });
 driverCache={key,value};
 return value;
}
function data(){
 const slices=JSON.parse(read(path.join(PIPE,'slices.json'),'[]'));
 const audit=dedupeAuditUsage(jsonl(path.join(PIPE,'logs/audit.jsonl')));
 const feedback={};for(const s of slices)feedback[s.id]=jsonl(path.join(PIPE,'round_feedback',s.id+'.jsonl')).slice(-8);
 const logs=fs.existsSync(path.join(PIPE,'logs'))?fs.readdirSync(path.join(PIPE,'logs')).filter(f=>f.endsWith('.log')).sort().slice(-6):[];
 const lock=read(path.join(PIPE,'runtime/pipeline.lock'),'').trim();
 const commits={};
 for(const r of ['monarch-core','monarch-persistence','metarch-truthsrc']){
  try{commits[r]=cp.execSync(`git log --since=2026-12-20 --date=format:%m-%d --format="%ad %h %s" -40`,{cwd:path.join(HOME,'Workspaces/mad-polaris',r),timeout:5000}).toString().trim().split('\n').filter(Boolean)}catch{commits[r]=[]}}
 const covSlice=slices.find(x=>x.status!=='done')||slices[slices.length-1];const coverageWave=covSlice?'wave_'+covSlice.id.slice(1,4):'';
 const coverage=[];try{for(const f of fs.readdirSync(path.join(EARS,coverageWave)).filter(f=>f.endsWith('.ears')&&!f.endsWith('.zh.ears')).sort()){
  const t=read(path.join(EARS,coverageWave,f),'').toLowerCase();
  coverage.push({file:f,items:(t.match(/items/g)||[]).length,amount:(t.match(/amount/g)||[]).length})}}catch{}
 let skills=[];try{skills=fs.readdirSync(path.join(HOME,'Workspaces/mad-polaris/.agents/skills')).filter(s=>!s.startsWith('.')).map(s=>s+'  '+fs.statSync(path.join(HOME,'Workspaces/mad-polaris/.agents/skills',s)).mtime.toLocaleString('sv-SE',{hour12:false}).slice(0,16))}catch{}
 let newestSrc=null;try{newestSrc=cp.execSync(`find src -type f -printf '%T@ %p\n' 2>/dev/null | sort -rn | head -1`,{cwd:REPO,timeout:5000}).toString().trim()}catch{}
 if(!newestSrc){try{newestSrc=cp.execSync(`find src -type f -exec stat -f '%m %N' {} + | sort -rn | head -1`,{cwd:REPO,timeout:5000}).toString().trim()}catch{}}
 let lockMtime=null;try{lockMtime=fs.statSync(path.join(PIPE,'runtime/pipeline.lock')).mtime.toISOString()}catch{}
const sliceEars=slices.map(sl=>({id:sl.id,files:(sl.ears_files||[]).map(f=>{let rules=0,ax=0,pred=0,rej=0,emit=0;try{const txt=read(path.join(EARS,f),"");for(const l of txt.split('\n')){const m=l.match(/^\s*\[([A-Z][A-Z0-9_-]*)\]/);if(m){if(m[1].startsWith("AX-"))ax++;else rules++}if(/^\s+\w+\s+=.+\bas\b/.test(l))pred++;if(/SHALL\s+reject/.test(l))rej++;if(/\bemit\b/i.test(l))emit++}}catch{}return{file:f,rules,axioms:ax,pred,rej,emit}})}));
const sliceScale=slices.map(sl=>{const targets=(sl.target_files||[]).filter(f=>!f.includes('*')&&!f.startsWith('..'));let files=0,loc=0;for(const tf of targets){const p=path.join(REPO,tf);try{if(fs.existsSync(p)&&fs.statSync(p).isFile()){files++;loc+=read(p,'').split('\n').length}}catch{}}return{id:sl.id,kind:sl.slice_kind||(sl.id.endsWith('-00')?'spec':'rules'),targetCount:(sl.target_files||[]).length,files,loc}});
 return {now:new Date().toISOString(),progress:{lockMtime,newestSrc,lastAuditTs:audit.length?audit[audit.length-1].ts:null},slices,audit,gateAudit:audit.filter(a=>a.event!=='start'&&(a.phase==='gate'||a.phase==='pre_gate_baseline')),reviewerAudit:audit.filter(a=>a.event!=='start'&&a.phase==='reviewer'),feedback,logs,lock,commits,skills,coverage,coverageWave,
  ears:earsStats(),git:gitStatus(),recent:recentFiles(),procs:procs(),
  sliceEars,sliceScale,driverSessions:driverSessions(),improvements:(()=>{try{return JSON.parse(read(path.join(__dirname,'improvements.json'),'[]'))}catch{return[]}})(),packet:read(path.join(PIPE,'slice_packet.md'),'').slice(0,2000)}}
const HTML=`<!doctype html><html lang=zh><meta charset=utf-8><title>Monarch Pipeline</title>
<style>body{font:14px/1.5 -apple-system,sans-serif;background:#0d1420;color:#dbe4f0;margin:20px;max-width:1200px}
h1{font-size:20px}h2{font-size:16px;margin-top:28px;color:#8fd0ff}table{border-collapse:collapse;width:100%}
td,th{border:1px solid #2a3a52;padding:5px 8px;text-align:right}th{background:#16233a}td:first-child,th:first-child{text-align:left}
.flow{display:flex;gap:6px;flex-wrap:wrap;margin:10px 0}.node{border:2px solid #2a3a52;border-radius:8px;padding:8px 12px;background:#131f33}
.node.done{border-color:#2e7d4f}.node.blocked{border-color:#ff7b72}.node.now{border-color:#ffb020;background:#3a2c10;box-shadow:0 0 12px #ffb02066}
.node small{display:block;color:#93a7c4}pre{background:#0a0f18;padding:10px;overflow:auto;max-height:300px;font-size:12px}
.bad{color:#ff7b72}.ok{color:#7ee2a0}.dim{color:#93a7c4}.card{background:#131f33;border:1px solid #2a3a52;border-radius:8px;padding:12px;margin:10px 0}</style>
<h1>Monarch Pipeline 看板 <span class=dim id=now></span></h1><div id=app>加载中…</div>
<script>
const lt=t=>new Date(t).toLocaleString('zh-CN',{hour12:false}).slice(5);const fmt=n=>n==null?'—':Math.round(n).toLocaleString(),min=s=>s==null?'—':(s/60).toFixed(1);
async function load(){const d=await(await fetch('/api')).json();render(d)}
function render(d){
 document.getElementById('now').textContent='· '+new Date(d.now).toLocaleTimeString()+' 自动刷新';
 const cur=d.slices.find(s=>s.status==='in_progress')||d.slices.find(s=>s.status==='blocked')||d.slices.find(s=>s.status==='pending');
 const last=d.audit[d.audit.length-1];
 // flow position: last audit event + what's presumably running next
 let html='';
 if(cur){const ev=d.audit.filter(a=>a.slice_id===cur.id);const le=ev[ev.length-1]||{};
  const stages=['specify','code','harden','ring5_retro'];
  html+='<div class=card><b>当前切片 '+cur.id+'</b> '+cur.title+'<div class=flow>';
  for(const st of stages){let cls='',sub='';
   if((cur.completed_stages||[]).includes(st)||(st==='ring5_retro'&&cur.status==='done')){cls='done';sub='完成'}
   else if(le.stage===st){cls='now';sub='attempt '+(le.attempt||'')+' · 最近事件 '+le.phase+' '+(le.rc!=null?'rc='+le.rc:'')+(le.ok!=null?(le.ok?' 通过':' 未过'):'')}
   html+='<div class="node '+cls+'">'+st+'<small>'+sub+'</small></div>'}
  html+='</div><div class=dim>角色顺序：worker（specifier/coder/harden_qa）→ gate 门禁 → reviewer 审查，打回则重试。最近事件 '+JSON.stringify(le)+'</div></div>'}
 // wave + slice progress
 {const done=d.slices.filter(x=>x.status==='done').length;
  html+='<div class=card><b>本波进度</b> '+done+'/'+d.slices.length+' 切片完成<div class=flow>';
  for(const x of d.slices){const cls=x.status==='done'?'done':x.status==='in_progress'?'now':x.status==='blocked'?'blocked':'';
   html+='<div class="node '+cls+'">'+x.id+'<small>'+x.status+' · '+(x.completed_stages||[]).join(',')+'</small></div>'}
  html+='</div></div>';
  if(cur){const ev=d.audit.filter(a=>a.slice_id===cur.id);const le=ev[ev.length-1]||{};
   const nextPhase=le.phase==='reviewer'&&le.verdict==='REJECT'?'worker 修复中':le.phase==='worker'?'gate':le.phase==='gate'&&le.ok?'reviewer':'worker';
   const sinceMin=le.ts?Math.round((Date.now()-new Date(le.ts))/60000):null;
   html+='<div class=card><b>'+cur.id+' 内部进度</b> 当前推定阶段：<b>'+(le.stage||'')+' / '+nextPhase+'</b>（上一事件 '+le.phase+' '+(le.verdict||(le.ok!=null?(le.ok?'通过':'未过'):''))+' 于 '+sinceMin+' 分钟前）';
   html+='<pre>'+ev.slice(-12).map(a=>lt(a.ts)+' '+a.stage+'/'+a.phase+' attempt '+(a.attempt||'-')+' '+(a.verdict||(a.rc!=null?'rc='+a.rc:'')||(a.ok!=null?'ok='+a.ok:''))+' '+min(a.elapsed_sec)+'min').join('\\n')+'</pre>';
   html+='<span class=dim>worker 单 attempt 硬上限 20 分钟；gate 约 5 分钟；reviewer 约 4-10 分钟。阶段为按上一事件推定，audit 落盘才确认。</span></div>'}}
 html+="<div class=card><b>Slice EARS 明细</b>"+(d.sliceEars||[]).map(x=>"<br>"+x.id+": "+x.files.length+" 文件 / "+x.files.reduce((a,f)=>a+f.rules,0)+" 规则 / "+x.files.reduce((a,f)=>a+f.axioms,0)+" axioms"+"<pre>"+x.files.map(f=>f.file+"  "+f.rules+"r/"+f.axioms+"ax").join('\\n')+"</pre>").join("")+"</div>";
 const pr=d.progress||{};const age=t=>t?Math.round((Date.now()-new Date(t))/60000)+' 分钟前':'—';
 const ns=(pr.newestSrc||'').split(' ');const nsAge=ns[0]?Math.round((Date.now()-ns[0]*1000)/60000)+' 分钟前':'—';
 html+='<div class=card><b>进度代理信号</b>（worker 无实时输出，靠这三个判断死活）<br>pipeline 锁：'+age(pr.lockMtime)+' · 最近 audit 事件：'+age(pr.lastAuditTs)+' · 最近源码写入：'+nsAge+' '+(ns.slice(1).join(' ')||'')+'<br><span class=dim>源码写入停滞但进程在跑 = worker 在思考/跑命令未落盘；三者全停滞且进程消失 = 已结束或卡死。worker 硬超时 1200 秒。</span></div>';
 html+='<h2>正在跑的进程</h2><pre>'+(d.procs.join('\\n')||'无')+'</pre>';
 html+='<h2>最近 30 分钟改动的文件（worker 的实时产出）</h2><pre>'+(d.recent.join('\\n')||'无')+'</pre>';
 html+='<h2>git 工作区</h2><pre>'+(d.git.join('\\n')||'干净')+'</pre>';
 // per-slice stats from audit
 html+='<h2>每切片统计（audit 汇总）</h2><table><tr><th>切片</th><th>状态</th><th>worker 次</th><th>reviewer 次</th><th>gate 次/过</th><th>耗时 min</th><th>未缓存输入</th><th>缓存读</th><th>输出</th><th>超时/配额</th></tr>';
 for(const s of d.slices){const ev=d.audit.filter(a=>a.slice_id===s.id&&a.event!=='start');
  const sum=(f)=>ev.reduce((x,a)=>x+(f(a)||0),0);
  html+='<tr><td>'+s.id+'</td><td>'+s.status+'</td><td>'+ev.filter(a=>a.phase==='worker').length+'</td><td>'+ev.filter(a=>a.phase==='reviewer').length+'</td><td>'+ev.filter(a=>a.phase==='gate').length+'/'+ev.filter(a=>a.phase==='gate'&&a.ok).length+'</td><td>'+min(sum(a=>a.elapsed_sec))+'</td><td>'+fmt(sum(a=>a.usage&&a.usage.input_tokens))+'</td><td>'+fmt(sum(a=>a.usage&&a.usage.cache_read_tokens))+'</td><td>'+fmt(sum(a=>a.usage&&a.usage.output_tokens))+'</td><td>'+ev.filter(a=>a.rc===124).length+'/'+ev.filter(a=>a.rc===3).length+'</td></tr>'}
 html+='</table><div class=dim>注：audit 全量汇总（.pipeline/logs/audit.jsonl）。</div>';
 // ears per wave + amortized
 html+='<h2>每波次 EARS 与规则</h2><table><tr><th>波次</th><th>EARS 文件</th><th>行</th><th>规则</th><th>axioms</th><th>reject</th><th>emit</th><th>规则/文件</th></tr>';
 for(const [w,e] of Object.entries(d.ears))html+='<tr><td>'+w+'</td><td>'+e.files+'</td><td>'+fmt(e.lines)+'</td><td>'+e.rules+'</td><td>'+e.axioms+'</td><td>'+e.reject+'</td><td>'+e.emit+'</td><td>'+(e.files?(e.rules/e.files).toFixed(1):'—')+'</td></tr>';
 html+='</table>';
 html+='<h2>最近事件（系统时间）</h2><pre>'+d.audit.slice(-15).map(a=>lt(a.ts)+' '+a.slice_id+' '+a.stage+'/'+a.phase+' a'+(a.attempt||'-')+' '+(a.rc!=null?'rc='+a.rc:'')+(a.ok!=null?' ok='+a.ok:'')+' '+min(a.elapsed_sec)+'min').join('\\n')+'</pre>';
 html+='<h2>维度覆盖 '+(d.coverageWave||'')+'（amount=0 红）</h2><table><tr><th>文件</th><th>items</th><th>amount</th></tr>'+(d.coverage||[]).map(c=>'<tr'+(c.amount===0&&c.items>2?' style="color:#ff7b72"':'')+'><td>'+c.file+'</td><td>'+c.items+'</td><td>'+c.amount+'</td></tr>').join('')+'</table>';
 html+='<h2>工具链/流程增强提交（12-20 起，三仓）</h2>';
 for(const [r,cs] of Object.entries(d.commits||{}))html+='<h3>'+r+'</h3><pre>'+cs.join('\\n').replace(/</g,'&lt;')+'</pre>';
 html+='<h2>Skills（.agents/skills，最后修改）</h2><pre>'+(d.skills||[]).join('\\n')+'</pre>';
 html+='<h2>当前 slice_packet</h2><pre>'+d.packet.replace(/</g,'&lt;')+'</pre>';
 document.getElementById('app').innerHTML=html}
load();setInterval(load,5000);
</script></html>`;
http.createServer((req,res)=>{
 if(req.url==='/api'){res.writeHead(200,{'content-type':'application/json'});res.end(JSON.stringify(data()))}
 else if(req.url==='/stitch'){res.writeHead(200,{'content-type':'text/html;charset=utf-8'});let h=read(path.join(__dirname,'dashboard-live.html'),HTML);h=h.replace(/<body[^>]*>/,m=>m+`<div id=prog style="display:none;background:linear-gradient(90deg,#0d1626,#14243f);color:#e8eef7;padding:12px 18px;font:500 14px/1.5 -apple-system,BlinkMacSystemFont,sans-serif;letter-spacing:.02em;border-bottom:1px solid rgba(255,176,32,.55);box-shadow:0 2px 12px rgba(0,0,0,.35)">进度加载中…</div><script>
async function prog(){try{const d=await(await fetch('/api')).json();const cur=d.slices.find(x=>x.status==='in_progress')||d.slices.find(x=>x.status==='blocked')||d.slices.find(x=>x.status==='pending');const done=d.slices.filter(x=>x.status==='done').length;const ev=cur?d.audit.filter(a=>a.slice_id===cur.id):[];const le=ev[ev.length-1]||{};const lt=t=>new Date(t).toLocaleTimeString([],{hour12:false});const since=le.ts?Math.round((Date.now()-new Date(le.ts))/60000):'-';document.getElementById('prog').innerHTML='EARS '+(d.sliceEars||[]).map(x=>x.id.slice(5)+":"+x.files.length+"f/"+x.files.reduce((a,f)=>a+f.rules,0)+"r").join(" ")+' · '+'<b>本波进度</b> '+done+'/'+d.slices.length+' 切片完成 · 当前 '+(cur?cur.id+' '+cur.status:'无')+' '+(le.stage||'')+' 上一事件 '+(le.phase||'')+' '+(le.verdict||'')+' '+lt(le.ts)+'（'+since+' 分钟前）· 最近源码写入 '+((d.progress&&d.progress.newestSrc)||'').split(' ').slice(1).join(' ')}catch(e){}}
prog();setInterval(prog,5000);</script>`);res.end(h)}
 else{res.writeHead(200,{'content-type':'text/html;charset=utf-8'});res.end(HTML)}
}).listen(PORT,()=>{console.log('http://localhost:'+PORT);try{const v=require('./check-no-hardcoded-status').check(__dirname);if(v.length)console.error('HARDCODE GUARD FAIL\n'+v.join('\n'));else console.log('hardcode guard: ok')}catch(e){console.error('hardcode guard failed to run: '+e.message)}});
