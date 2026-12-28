'use strict';
const bridge=window.codexProxyPlugin, el=id=>document.getElementById(id);
const theme=()=>document.documentElement.classList.toggle('dark',bridge?.theme==='dark');
theme();window.addEventListener('codex-proxy-themechange',theme);
const format=ms=>new Date(ms).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false});
let state, busy=false,timer;
function render(s){
  state=s; el('count').textContent=s.count+' 个';
  el('result').className=s.start&&!s.pending&&!s.skipped?'ok':'';
  const status=s.pending?'正在处理':s.skipped?'部分完成':'已完成';
  el('result').textContent=s.start?`${status} · 成功 ${s.done} / ${s.total}${s.skipped?'，跳过 '+s.skipped+' 个（已删除或额度配置发生变化）':''}\n周期起点　${format(s.start)}\n周期结束　${format(s.end)}`:'尚未通过本插件重置周额度。';
  el('reset').disabled=!s.count||s.pending||s.cooldown>0;
  el('reset').textContent=s.pending?'重置中…':s.cooldown>0?'防重复点击中':'全员重置';
  if(s.pending||s.cooldown>0)timer=setTimeout(()=>request(false),s.pending?2500:s.cooldown+300);
}
async function request(reset){
 if(busy||(reset&&(!state||el('reset').disabled)))return;
 el('approval').hidden=true;
 busy=true;clearTimeout(timer);el('reset').disabled=el('refresh').disabled=true;
 el('msg').textContent='';if(reset)el('reset').textContent='重置中…';
 try{
   const call=reset?{method:'POST',path:'reset',contentType:'application/json',body:new TextEncoder().encode(JSON.stringify({action:'reset-weekly',count:state.count,generation:state.generation})).buffer}:{method:'GET',path:'summary'};
   const r=await bridge.request(call), data=JSON.parse(new TextDecoder().decode(r.body));
   if(r.status!==200){
     el('msg').textContent=data.error==='managed'?'存在由其他规则接管的周周期，未执行重置。':'状态已变化或正在处理，请刷新状态后核对。';
     el('reset').textContent='全员重置';return;
   }
   render(data);
 }catch{
   el('msg').textContent=reset?'结果未确认，请刷新状态核对，切勿重复提交。':'读取失败，请刷新状态。';
   el('result').textContent='状态待核对';el('reset').textContent='全员重置';
 }finally{busy=false;el('refresh').disabled=false;}
}
el('refresh').onclick=()=>request(false);el('reset').onclick=()=>{
  if (!state || busy) return;
  el('warning').textContent='确定重置全部 '+state.count+' 把 Key 的周额度？此操作不能撤销。';
  el('approval').hidden=false;
  el('cancel').focus();
};
el('cancel').onclick=()=>{el('approval').hidden=true;el('reset').focus()};
el('apply').onclick=()=>{if(!el('approval').hidden)request(true)};
request(false);
