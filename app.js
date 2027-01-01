const $=id=>document.getElementById(id);
const el=(tag,text,props={})=>Object.assign(document.createElement(tag),{textContent:text||''},props);
let S={providers:[],mcp:[],plugins:[],chats:[],cur:0,prov:0},files=[],abort=null,db;
const store=(mode,fn)=>new Promise((ok,no)=>{const t=db.transaction('k',mode),r=fn(t.objectStore('k'));t.oncomplete=()=>ok(r.result);t.onerror=()=>no(t.error)});
const save=()=>store('readwrite',s=>s.put(S,'s')).catch(e=>alert('تعذر الحفظ: '+e.message));
const chat=()=>S.chats[S.cur];
function newChat(){S.chats.unshift({title:'محادثة جديدة',msgs:[]});S.cur=0}

const md=s=>el('span','',{innerHTML:s.replace(/[&<>"]/g,c=>'&#'+c.charCodeAt(0)+';').replace(/`([^`\n]+)`/g,'<code>$1</code>').replace(/\*\*([^*\n]+)\*\*/g,'<b>$1</b>').replace(/^#{1,4} (.*)$/gm,'<b>$1</b>').replace(/^[*-] /gm,'• ')});
const copyBtn=t=>el('button','نسخ',{className:'copy',onclick(e){navigator.clipboard.writeText(t);e.target.textContent='تم النسخ'}});
function bubble(m){const d=el('div','',{className:'m '+m.role,dir:'auto'});
 (m.files||[]).forEach(f=>d.append(f.type.startsWith('image/')?el('img','',{src:f.data,alt:f.name}):el('div','📄 '+f.name)));
 (m.text||'').split('```').forEach((p,i)=>{if(i%2){const code=p.replace(/^[\w+-]*\n/,'');d.append(el('pre',code),copyBtn(code))}else d.append(md(p))});
 (m.calls||[]).forEach(c=>{const x=el('details');x.append(el('summary','أداة: '+c.name),el('pre',JSON.stringify(c.args)+'\n'+(c.result??'')));d.append(x)});
 if(m.role=='assistant'){if(!m.text&&!m.calls)d.append(el('span','بيكتب…'));else if(m.text)d.append(copyBtn(m.text))}
 return d}
function render(){
 $('log').replaceChildren(...chat().msgs.map(bubble));
 if(!chat().msgs.length)$('log').append(el('div',S.providers.length?'تحب نبدأ بإيه؟':'ضيف مزوّد ومفتاح API من الإعدادات.',{className:'empty'}));
 $('chats').replaceChildren(...S.chats.map((c,i)=>{const row=el('div','',{style:'display:flex;gap:2px'});
  row.append(el('button',c.title,{style:'flex:1;overflow:hidden;white-space:nowrap;text-overflow:ellipsis',className:i==S.cur?'sel':'',onclick(){if(abort)return;S.cur=i;$('side').className='';render()}}),
  el('button','✕',{ariaLabel:'مسح',onclick(){if(abort||!confirm('تمسح المحادثة؟'))return;S.chats.splice(i,1);if(!S.chats.length)newChat();S.cur=0;save();render()}}));return row}));
 $('prov').replaceChildren(...S.providers.map((p,i)=>{const g=el('optgroup','',{label:p.name});
  g.append(...(p.chosen?.length?p.chosen:[p.model]).filter(Boolean).map(v=>el('option',v,{value:i+'|'+v})));return g}));
 const p=S.providers[S.prov];if(p)$('prov').value=S.prov+'|'+p.model;
 $('log').scrollTop=1e9}

const hdr=p=>({...(p.type=='anthropic'?{'x-api-key':p.key,'anthropic-version':'2023-06-01','anthropic-dangerous-direct-browser-access':'true'}:p.key?{Authorization:'Bearer '+p.key}:{}),...JSON.parse(p.headers||'{}')});
async function getModels(p){
 let base=p.url.trim().replace(/\/+$/,'').replace(/\/(chat\/completions|messages|models)$/,''),err;
 for(const b of /\/v\d/.test(base)?[base]:[base,base+'/v1'])try{
  const r=await fetch(b+'/models'+(p.type=='anthropic'?'?limit=1000':''),{headers:hdr(p)});
  if(!r.ok)throw Error('HTTP '+r.status);
  const j=await r.json(),list=(j.data||j.models||j).map(m=>(m.id||m.name||m).replace(/^models\//,'')).sort();
  if(!list.length)throw Error('مفيش نماذج');
  p.url=b;return list}catch(e){err=e}
 throw err}

/* MCP: Streamable HTTP */
async function rpc(s,method,params,notify){
 const id=notify?undefined:crypto.randomUUID();
 const post=body=>{const h={'Content-Type':'application/json',Accept:'application/json, text/event-stream',...JSON.parse(s.headers||'{}')};
  const t=s.auth?.access_token||s.token;if(t)h.Authorization='Bearer '+t;if(s.sid)h['Mcp-Session-Id']=s.sid;if(s.ver)h['MCP-Protocol-Version']=s.ver;
  return fetch(s.url,{method:'POST',headers:h,signal:abort?.signal,body:JSON.stringify({jsonrpc:'2.0',...body})})};
 if(s.auth?.expires<Date.now())await refresh(s);
 let r=await post({id,method,params});
 if(r.status==401&&s.auth?.refresh_token){await refresh(s);r=await post({id,method,params})}
 if(!r.ok)throw Error(r.status==401?'محتاج تسجيل دخول (OAuth أو Token)':'HTTP '+r.status);
 s.sid=r.headers.get('Mcp-Session-Id')||s.sid;if(notify)return;
 let j;
 if(r.headers.get('content-type')?.includes('event-stream'))await sse(r,d=>{
   if(d.id===id&&!d.method){j=d;return true}
   if(d.method&&d.id!==undefined)post(d.method=='ping'?{id:d.id,result:{}}:{id:d.id,error:{code:-32601,message:'Not supported'}})});
 else j=await r.json();
 if(!j||j.error)throw Error(j?.error?.message||'no response');return j.result}
async function all(s,method,key){const out=[];let cursor;do{const r=await rpc(s,method,cursor?{cursor}:{});out.push(...r[key]);cursor=r.nextCursor}while(cursor);return out}
async function connect(m){const s={...m};
 const init=await rpc(s,'initialize',{protocolVersion:'2025-06-18',capabilities:{},clientInfo:{name:'marsam',version:'3'}});
 s.ver=init.protocolVersion;await rpc(s,'notifications/initialized',{},true);
 const c=init.capabilities||{};
 return{s,list:c.tools?await all(s,'tools/list','tools'):[],resources:c.resources?await all(s,'resources/list','resources'):[],templates:c.resources?await all(s,'resources/templates/list','resourceTemplates').catch(()=>[]):[],prompts:c.prompts?await all(s,'prompts/list','prompts'):[],note:init.instructions}}
const flat=r=>{const t=(r.content||r.contents||[]).map(c=>c.text??c.resource?.text??c.uri??'['+(c.type||c.mimeType)+']').join('\n')||JSON.stringify(r.structuredContent??r);return r.isError?'Error: '+t:t};

/* OAuth 2.1 + PKCE */
const b64u=b=>btoa(String.fromCharCode(...new Uint8Array(b))).replace(/\+/g,'-').replace(/\//g,'_').replace(/=/g,'');
const redirectUri=()=>location.origin+location.pathname;
const getJSON=async urls=>{for(const u of urls)try{const r=await fetch(u);if(r.ok)return await r.json()}catch{}};
async function login(m){
 const u=new URL(m.url),path=u.pathname.replace(/\/$/,'');
 let hint;try{const r=await fetch(m.url,{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'});hint=r.headers.get('WWW-Authenticate')?.match(/resource_metadata="([^"]+)"/)?.[1]}catch{}
 const pr=await getJSON([hint,u.origin+'/.well-known/oauth-protected-resource'+path,u.origin+'/.well-known/oauth-protected-resource'].filter(Boolean));
 const iss=new URL(pr?.authorization_servers?.[0]||u.origin),p=iss.pathname.replace(/\/$/,'');
 const meta=await getJSON([iss.origin+'/.well-known/oauth-authorization-server'+p,iss.origin+'/.well-known/openid-configuration'+p,iss.origin+p+'/.well-known/openid-configuration']);
 if(!meta)throw Error('الخادم مش بينشر بيانات OAuth أو مانع المتصفح');
 let client_id=m.clientId;
 if(!client_id){if(!meta.registration_endpoint)throw Error('الخدمة محتاجة Client ID، اعمله عندهم واكتبه');
  const r=await fetch(meta.registration_endpoint,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({client_name:'Marsam',redirect_uris:[redirectUri()],grant_types:['authorization_code','refresh_token'],response_types:['code'],token_endpoint_auth_method:'none'})});
  if(!r.ok)throw Error('فشل التسجيل HTTP '+r.status);client_id=(await r.json()).client_id}
 const rand=()=>b64u(crypto.getRandomValues(new Uint8Array(32)));
 const verifier=rand(),state=rand(),resource=pr?.resource||m.url;
 const url=new URL(meta.authorization_endpoint);
 const q={response_type:'code',client_id,redirect_uri:redirectUri(),state,resource,code_challenge:b64u(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(verifier))),code_challenge_method:'S256'};
 const scope=pr?.scopes_supported?.join(' ');if(scope)q.scope=scope;
 for(const k in q)url.searchParams.set(k,q[k]);
 S.oauth={state,verifier,client_id,resource,issuer:meta.issuer,token:meta.token_endpoint,url:m.url};
 await save();location.assign(url)}
async function tokenCall(url,data){const r=await fetch(url,{method:'POST',body:new URLSearchParams(data)});if(!r.ok)throw Error('OAuth token HTTP '+r.status);return r.json()}
async function finish(link){
 const q=new URL(link).searchParams,o=S.oauth;
 if(!o||q.get('state')!==o.state)throw Error('الرابط ده مش لمحاولة الدخول الحالية');
 if(q.get('iss')&&q.get('iss')!==o.issuer)throw Error('مصدر OAuth غير متطابق');
 if(!q.get('code'))throw Error(q.get('error')||'مفيش code');
 const t=await tokenCall(o.token,{grant_type:'authorization_code',code:q.get('code'),redirect_uri:redirectUri(),client_id:o.client_id,code_verifier:o.verifier,resource:o.resource});
 const m=S.mcp.find(m=>m.url==o.url);if(!m)throw Error('الخادم اتمسح');
 m.auth={...t,expires:t.expires_in?Date.now()+(t.expires_in-60)*1000:undefined,client_id:o.client_id,token:o.token,resource:o.resource};
 delete S.oauth;sessions.clear();await save();alert('تم تسجيل الدخول')}
async function refresh(s){const o=s.auth;if(!o.refresh_token)return;
 const t=await tokenCall(o.token,{grant_type:'refresh_token',refresh_token:o.refresh_token,client_id:o.client_id,resource:o.resource});
 Object.assign(o,t,{expires:t.expires_in?Date.now()+(t.expires_in-60)*1000:undefined});await save()}

async function showPrompts(){const d=$('dlg');d.replaceChildren(el('button','إغلاق',{onclick:()=>d.close()}),el('h3','قوالب من خوادم MCP'));d.showModal();
 for(const m of S.mcp.filter(m=>m.on!='متوقف'))try{const{s,prompts}=await connect(m);
  prompts.forEach(p=>d.append(el('button',m.name+': '+(p.title||p.name),{async onclick(){try{
   const args={};for(const x of p.arguments||[]){const v=prompt(x.description||x.name);if(v===null)return;if(v)args[x.name]=v}
   const r=await rpc(s,'prompts/get',{name:p.name,arguments:args});
   $('text').value=r.messages.map(x=>x.content.text??x.content.resource?.text??'').join('\n');d.close()}catch(e){alert(e.message)}}})))
 }catch(e){d.append(el('div',m.name+': '+e.message))}}

async function tools(){
 const out=[],add=(name,description,schema,auto,run)=>out.push({name:(out.length+'_'+name).replace(/[^\w-]/g,'_').slice(0,64),description,schema:schema||{type:'object',properties:{}},auto,run});
 for(const p of S.plugins)if(p.on!='متوقف')try{add(p.name,p.description,JSON.parse(p.parameters||'null'),p.ask=='لا',a=>new (Object.getPrototypeOf(async()=>{}).constructor)('args',p.code)(a))}catch(e){alert('Plug-in '+p.name+': '+e.message)}
 await Promise.all(S.mcp.filter(m=>m.on!='متوقف').map(async m=>{const key=JSON.stringify(m);try{
  if(!sessions.has(key))sessions.set(key,connect(m));
  const{s,list,resources,templates,note}=await sessions.get(key);
  const call=(method,p)=>rpc(s,method,p).then(flat).catch(e=>{sessions.delete(key);throw e});
  if(resources.length||templates.length){add(m.name+'_list_resources','List resources. '+(note||''),null,true,async()=>({resources,templates}));add(m.name+'_read_resource','Read a resource by URI',{type:'object',properties:{uri:{type:'string'}},required:['uri']},m.ask=='لا',x=>call('resources/read',x))}
  list.forEach(t=>add(t.name,t.description,t.inputSchema,m.ask=='لا',a=>call('tools/call',{name:t.name,arguments:a})))
 }catch(e){sessions.delete(key);alert('MCP '+m.name+': '+e.message)}}));
 return out}

async function sse(r,on){const rd=r.body.getReader(),dec=new TextDecoder();let b='';
 for(;;){const{done,value}=await rd.read();b+=dec.decode(value,{stream:!done});const L=b.split('\n');b=done?'':L.pop();
  for(const l of L){if(!l.startsWith('data:'))continue;const t=l.slice(5).trim();if(!t||t=='[DONE]')continue;
   const d=JSON.parse(t);if(d.error&&!d.jsonrpc)throw Error(d.error.message);if(on(d)){rd.cancel();return}}
  if(done)return}}

const b64=d=>d.split(',')[1];
const fileText=f=>`<file name="${f.name}">\n${f.text}\n</file>`;
function toOpenAI(msgs){const out=[];for(const m of msgs){
 if(m.role=='user'){const c=(m.files||[]).map(f=>f.type.startsWith('image/')?{type:'image_url',image_url:{url:f.data}}:f.type=='application/pdf'?{type:'file',file:{filename:f.name,file_data:f.data}}:{type:'text',text:fileText(f)});
  out.push({role:'user',content:c.length?[...c,{type:'text',text:m.text||' '}]:m.text})}
 else{const a={role:'assistant',content:m.text||''};if(m.calls?.length)a.tool_calls=m.calls.map(c=>({id:c.id,type:'function',function:{name:c.name,arguments:JSON.stringify(c.args)},...(c.extra&&{extra_content:c.extra})}));out.push(a);
  (m.calls||[]).forEach(c=>out.push({role:'tool',tool_call_id:c.id,content:c.result||''}))}}
 return out}
function toAnthropic(msgs){const out=[];for(const m of msgs){
 if(m.role=='user'){const c=(m.files||[]).map(f=>f.type.startsWith('image/')?{type:'image',source:{type:'base64',media_type:f.type,data:b64(f.data)}}:f.type=='application/pdf'?{type:'document',source:{type:'base64',media_type:f.type,data:b64(f.data)}}:{type:'text',text:fileText(f)});
  if(m.text)c.push({type:'text',text:m.text});out.push({role:'user',content:c})}
 else{const c=m.raw||[...(m.text?[{type:'text',text:m.text}]:[]),...(m.calls||[]).map(x=>({type:'tool_use',id:x.id,name:x.name,input:x.args}))];
  if(c.length)out.push({role:'assistant',content:c});
  if(m.calls?.length)out.push({role:'user',content:m.calls.map(x=>({type:'tool_result',tool_use_id:x.id,content:x.result||''}))})}}
 return out}

async function ask(p,msgs,T,m,draw){
 const ant=p.type=='anthropic',base=p.url.replace(/\/+$/,'');
 const headers={'Content-Type':'application/json',...(ant?{'x-api-key':p.key,'anthropic-version':'2023-06-01','anthropic-dangerous-direct-browser-access':'true'}:{Authorization:'Bearer '+p.key}),...JSON.parse(p.headers||'{}')};
 const body={model:p.model,stream:true,messages:(ant?toAnthropic:toOpenAI)(msgs)};
 if(ant)body.max_tokens=8192;
 if(p.system){if(ant)body.system=p.system;else body.messages.unshift({role:'system',content:p.system})}
 if(T.length)body.tools=T.map(t=>ant?{name:t.name,description:t.description||'',input_schema:t.schema}:{type:'function',function:{name:t.name,description:t.description||'',parameters:t.schema}});
 const go=()=>fetch(base+(ant?'/messages':'/chat/completions'),{method:'POST',headers,body:JSON.stringify(body),signal:abort.signal});
 let r=await go();if(r.status==429||r.status>=500){await new Promise(f=>setTimeout(f,1500));r=await go()}
 if(!r.ok)throw Error(r.status+' '+(await r.text()).slice(0,400));
 const blocks=[],calls=[];
 await sse(r,d=>{
  if(ant){const i=d.index;
   if(d.type=='content_block_start')blocks[i]={...d.content_block};
   if(d.type=='content_block_delta'){const x=d.delta,k=blocks[i];
    if(x.text){k.text+=x.text;m.text+=x.text}
    if(x.partial_json)k.json=(k.json||'')+x.partial_json;
    if(x.thinking)k.thinking+=x.thinking;
    if(x.signature)k.signature=x.signature}}
  else{const x=d.choices?.[0]?.delta;if(!x)return;m.text+=x.content||'';
   for(const t of x.tool_calls||[]){const c=calls[t.index??calls.length]??={id:'',name:'',json:''};
    if(t.id)c.id=t.id;if(t.function?.name)c.name=t.function.name;c.json+=t.function?.arguments||'';if(t.extra_content)c.extra=t.extra_content}}
  draw()});
 if(ant){for(const k of blocks)if(k.type=='tool_use'){k.input=JSON.parse(k.json||'{}');delete k.json;calls.push({id:k.id,name:k.name,args:k.input})}m.raw=blocks.filter(Boolean)}
 m.calls=calls.filter(Boolean).map((c,i)=>({id:c.id||'call'+Date.now()+i,name:c.name,args:c.args||JSON.parse(c.json||'{}'),extra:c.extra}))}

async function send(){
 if(abort){abort.abort();return}
 const p=S.providers[S.prov],text=$('text').value.trim();
 if(!p)return settings();if(!text&&!files.length)return;
 const c=chat();if(!c.msgs.length)c.title=(text||files[0].name).slice(0,30);
 c.msgs.push({role:'user',text,files});files=[];chips();$('text').value='';$('text').style.height='';
 abort=new AbortController();$('send').textContent='إيقاف';render();
 let m;
 try{const T=await tools();
  for(let step=0;step<10;step++){
   m={role:'assistant',text:''};c.msgs.push(m);let node=bubble(m),raf=0;$('log').querySelector('.empty')?.remove();$('log').append(node);
   const paint=()=>{raf=0;const L=$('log'),near=L.scrollHeight-L.scrollTop-L.clientHeight<120,n=bubble(m);node.replaceWith(n);node=n;if(near)L.scrollTop=1e9};
   await ask(p,c.msgs.slice(0,-1),T,m,()=>{raf||=requestAnimationFrame(paint)});
   cancelAnimationFrame(raf);paint();
   if(!m.calls.length)break;
   for(const call of m.calls){const t=T.find(t=>t.name==call.name);
    try{if(!t)throw Error('unknown tool');
     call.result=t.auto||confirm('تشغيل الأداة '+call.name+'؟\n'+JSON.stringify(call.args).slice(0,300))?await t.run(call.args).then(r=>typeof r=='string'?r:JSON.stringify(r)??'done'):'User declined'}
    catch(e){call.result='Error: '+e.message}}
   render()}
 }catch(e){
  if(m&&c.msgs.at(-1)===m){m.calls=[];delete m.raw;if(!m.text)c.msgs.pop()}
  if(e.name!='AbortError')alert(e.message)}
 abort=null;$('send').textContent='إرسال';save();render()}

function chips(){$('chips').replaceChildren(...files.map((f,i)=>el('button','✕ '+f.name,{onclick(){files.splice(i,1);chips()}})))}
const read=(f,how)=>new Promise((ok,no)=>{const r=new FileReader();r.onload=()=>ok(r.result);r.onerror=no;r[how](f)});
$('file').onchange=async e=>{for(const f of e.target.files){
 if(f.size>15e6){alert(f.name+': أكبر من 15MB');continue}
 if(/^image\/(png|jpeg|gif|webp)$/.test(f.type)||f.type=='application/pdf')files.push({name:f.name,type:f.type,data:await read(f,'readAsDataURL')});
 else{const text=await read(f,'readAsText');if(text.includes('\0'))alert(f.name+': النوع ده مش مدعوم');else files.push({name:f.name,type:'text/plain',text})}}
 chips();e.target.value=''};

const PRE={'Custom URL':['openai',''],OpenAI:['openai','https://api.openai.com/v1'],Anthropic:['anthropic','https://api.anthropic.com/v1'],OpenRouter:['openai','https://openrouter.ai/api/v1'],Gemini:['openai','https://generativelanguage.googleapis.com/v1beta/openai'],Groq:['openai','https://api.groq.com/openai/v1'],DeepSeek:['openai','https://api.deepseek.com/v1']};
const ON=['on','الحالة',['شغال','متوقف']],ASK=['ask','تأكيد قبل التشغيل',['نعم','لا']];
const F={
 providers:['مزوّدين AI',[['service','الخدمة',Object.keys(PRE)],['name','الاسم'],['url','Base URL'],['type','نوع الـ API',['openai','anthropic']],['key','API Key'],['system','System prompt','area'],['headers','Headers إضافية (JSON)','area']]],
 mcp:['خوادم MCP',[['name','الاسم'],['url','رابط الخادم (Streamable HTTP)'],['token','Token (اختياري)'],['clientId','OAuth Client ID (اختياري)'],['headers','Headers إضافية (JSON)','area'],ON,ASK]],
 plugins:['Plug-ins',[['name','الاسم بالإنجليزي'],['description','بتعمل إيه'],['parameters','Parameters (JSON Schema)','area'],['code','كود JavaScript: استخدم args وارجع النتيجة بـ return','area'],ON,ASK]]};
const READY=[{name:'now',description:'Current date and time',code:'return new Date().toString()'},{name:'calculator',description:'Evaluate a math expression',parameters:'{"type":"object","properties":{"expression":{"type":"string"}},"required":["expression"]}',code:"if(!/^[\\d+\\-*/().% ]+$/.test(args.expression))throw Error('bad expression');return Function('return '+args.expression)()"}];
function settings(){const d=$('dlg');
 d.replaceChildren(el('button','إغلاق',{onclick(){d.close();render()}}));
 for(const[k,[title,fields]]of Object.entries(F)){d.append(el('h3',title));
  S[k].forEach((x,i)=>d.append(el('button',x.name,{onclick:()=>edit(k,fields,i)})));
  d.append(el('button','＋ إضافة',{className:'go',onclick:()=>edit(k,fields,S[k].length)}))}
 d.append(el('button','إضافة Plug-ins جاهزة',{onclick(){S.plugins.push(...READY.filter(r=>!S.plugins.some(p=>p.name==r.name)).map(r=>({...r})));save();settings()}}));
 if(!d.open)d.showModal()}
function edit(k,fields,i){const d=$('dlg'),x={...S[k][i]},inputs={};d.replaceChildren();
 for(const[key,label,kind]of fields){const n=el(Array.isArray(kind)?'select':kind?'textarea':'input');
  if(Array.isArray(kind))n.append(...kind.map(v=>el('option',v)));
  n.value=x[key]||(Array.isArray(kind)?kind[0]:'');if(key=='key'||key=='token')n.type='password';
  inputs[key]=n;d.append(el('label',label),n)}
 const collect=()=>{for(const key in inputs)x[key]=inputs[key].value.trim();
  try{JSON.parse(x.headers||'{}');JSON.parse(x.parameters||'{}');return true}catch{alert('JSON غير صحيح')}};
 const status=el('div','',{role:'status'});
 const test=(label,job)=>el('button',label,{async onclick(e){if(!collect())return;e.target.disabled=true;status.textContent='جاري الاتصال…';
  try{await job()}catch(err){status.textContent='فشل: '+err.message+' (راجع الرابط والمفتاح، ولازم الخادم يسمح بـ CORS)'}e.target.disabled=false}});
 if(k=='providers'){
  inputs.service.onchange=()=>{const n=inputs.service.value,[type,url]=PRE[n];inputs.type.value=type;inputs.url.value=url;if(url)inputs.name.value=n};
  x.chosen??=x.model?[x.model]:[];
  const box=el('div'),list=el('div','',{style:'max-height:260px;overflow:auto;margin-bottom:8px'});
  const search=el('input','',{placeholder:'ابحث في النماذج',oninput:()=>fill()});
  const manual=el('input','',{placeholder:'أو اكتب اسم نموذج واضغط Enter',onchange(){const v=manual.value.trim();if(v&&!x.chosen.includes(v))x.chosen.push(v);manual.value='';fill()}});
  const count=el('b');
  const fill=()=>{count.textContent='النماذج المختارة: '+x.chosen.length;
   list.replaceChildren(...[...new Set([...x.chosen,...(x.models||[])])].filter(v=>v.toLowerCase().includes(search.value.toLowerCase())).map(v=>{
    const row=el('label','',{style:'display:flex;gap:10px;padding:6px;direction:ltr'});
    const c=el('input','',{type:'checkbox',checked:x.chosen.includes(v),style:'width:22px;margin:0',onchange(){x.chosen=c.checked?[...x.chosen,v]:x.chosen.filter(y=>y!=v);count.textContent='النماذج المختارة: '+x.chosen.length}});
    row.append(c,el('span',v));return row}))};
  box.append(count,search,list,manual);fill();
  const load=test('جلب النماذج',async()=>{x.chosen??=[];x.models=await getModels(x);inputs.url.value=x.url;fill();status.textContent='تم: '+x.models.length+' نموذج'});
  inputs.key.onchange=()=>{if(inputs.url.value)load.click()};
  inputs.key.after(load,status,box)}
 if(k=='mcp')d.append(test('تسجيل الدخول OAuth',async()=>{if(!x.name||!x.url)throw Error('اكتب الاسم والرابط');S[k][i]=x;await login(x)}),el('button','الصق رابط الرجوع',{async onclick(){const v=prompt('الصق الرابط');if(v)try{await finish(v.trim());settings()}catch(e){alert(e.message)}}}));
 if(k=='mcp')d.append(test('اختبار الاتصال',async()=>{const{list}=await connect(x);status.textContent='متصل، الأدوات: '+list.map(t=>t.name).join('، ')}),status);
 d.append(el('div'),el('button','حفظ',{className:'go',onclick(){if(!collect())return;
   if(!x.name)return alert('اكتب الاسم');
   if(k=='providers'){if(!x.url||!x.chosen.length)return alert('محتاج الرابط ونموذج واحد على الأقل');if(!x.chosen.includes(x.model))x.model=x.chosen[0]}
   if(x.auth&&S[k][i]?.url!=x.url)delete x.auth;
   S[k][i]=x;if(k=='providers')S.prov=i;save();settings()}}),
  el('button','رجوع',{onclick:settings}),
  el('button','حذف',{onclick(){if(confirm('تأكيد الحذف؟')){S[k].splice(i,1);if(k=='providers')S.prov=0;save();settings()}}}))}

$('send').onclick=send;$('prompts').onclick=showPrompts;$('cfg').onclick=settings;$('attach').onclick=()=>$('file').click();
$('menu').onclick=()=>$('side').classList.toggle('open');
$('new').onclick=()=>{if(abort)return;newChat();$('side').className='';render()};
$('prov').onchange=e=>{const v=e.target.value,i=v.indexOf('|');S.prov=+v.slice(0,i);S.providers[S.prov].model=v.slice(i+1);save()};
$('text').oninput=e=>{e.target.style.height='auto';e.target.style.height=e.target.scrollHeight+'px'};
$('text').onkeydown=e=>{if(e.key=='Enter'&&!e.shiftKey&&!e.isComposing&&matchMedia('(pointer:fine)').matches){e.preventDefault();send()}};
const open=indexedDB.open('marsam',1);
open.onupgradeneeded=()=>open.result.createObjectStore('k');
open.onsuccess=async()=>{db=open.result;S=await store('readonly',s=>s.get('s'))||S;if(!S.chats.length)newChat();render();
 if(/[?&](code|error)=/.test(location.search)){const link=location.href;history.replaceState(null,'',redirectUri());
  if(S.oauth)finish(link).catch(e=>alert(e.message));
  else{$('dlg').replaceChildren(el('p','انسخ الرابط وارجع للتطبيق، وفي إعدادات الخادم اضغط «الصق رابط الرجوع».'),copyBtn(link));$('dlg').showModal()}}};
document.onvisibilitychange=async()=>{if(!document.hidden&&db&&!abort&&!$('dlg').open){S=await store('readonly',s=>s.get('s'))||S;render()}};
navigator.serviceWorker?.register('sw.js');
