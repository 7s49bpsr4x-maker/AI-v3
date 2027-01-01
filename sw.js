const C='marsam-v1';
self.addEventListener('fetch',e=>{
 const r=e.request;if(r.method!='GET'||new URL(r.url).origin!=location.origin||new URL(r.url).search)return;
 e.respondWith(fetch(r).then(res=>{if(res.ok){const c=res.clone();caches.open(C).then(x=>x.put(r,c))}return res}).catch(()=>caches.match(r)))});
