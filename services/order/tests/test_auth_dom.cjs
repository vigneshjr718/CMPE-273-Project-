const {test}=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const {JSDOM}=require('jsdom');
const web=path.join(__dirname,'../web');
const html=fs.readFileSync(path.join(web,'index.html'),'utf8');
const scripts=['model.js','auth.js','app.js'].map(n=>fs.readFileSync(path.join(web,n),'utf8'));
const settle=async f=>{for(let i=0;i<100;i++){if(f())return;await new Promise(r=>setTimeout(r,3));}assert.fail('UI did not settle');};
function setup({user=null,unavailable=false,savedCart=null,success=false}={}){
 const dom=new JSDOM(html,{url:'http://localhost:8080/'+(success?'?auth=success#order-builder':''),runScripts:'outside-only',pretendToBeVisual:true});
 const w=dom.window,posts=[],state={user,unavailable};
 w.matchMedia=()=>({matches:true});w.HTMLElement.prototype.scrollIntoView=()=>{};
 if(savedCart)w.localStorage.setItem('partstream.cart.v1',JSON.stringify(savedCart));
 w.localStorage.setItem('partstream.recent.v1',JSON.stringify([{id:'ord-previous-customer'}]));
 w.fetch=async(url,opts={})=>{
  if(url==='/assets/catalog.json')return new Response(fs.readFileSync(path.join(web,'catalog.json'),'utf8'));
  if(url==='/auth/session'){
   if(state.unavailable)throw Error('offline');
   return new Response(JSON.stringify({enabled:true,user:state.user,providers:['google'],csrf_token:state.user?'server-csrf':null}));
  }
  if(url==='/auth/logout'){assert.equal(opts.headers['X-CSRF-Token'],'server-csrf');state.user=null;return new Response('{}');}
  if(url==='/api/orders'){assert.ok(state.user);posts.push(opts);return new Response(JSON.stringify({order_id:'ord-auth-ui',status:'PROCESSING',lines:JSON.parse(opts.body).lines}),{status:202});}
  if(url==='/api/status/orders/ord-auth-ui')return new Response(JSON.stringify({order_id:'ord-auth-ui',status:'FULFILLED',flags:{terminal:true},lines:[]}));
  throw Error('Unexpected '+url);
 };
 scripts.forEach(s=>w.eval(s));
 const click=s=>{assert.ok(w.document.querySelector(s),s);w.document.querySelector(s).click();};
 const submit=()=>w.document.querySelector('#order-form').dispatchEvent(new w.Event('submit',{cancelable:true,bubbles:true}));
 return {dom,w,posts,state,click,submit};
}
test('signed-out cart and browsing work; checkout and tracking request real login',async()=>{
 const h=setup();try{
  await settle(()=>h.w.document.querySelector('[data-add]'));h.click('[data-add]');h.submit();
  await settle(()=>h.w.document.querySelector('#login-dialog').hasAttribute('open'));
  assert.equal(h.posts.length,0);assert.ok(JSON.parse(h.w.localStorage.getItem('partstream.cart.v1')).length);
  assert.equal(h.w.document.querySelector('#login-providers a').getAttribute('href'),'/auth/login/google');
  assert.equal(h.w.document.querySelector('#recent-orders').textContent,'');
  h.click('#login-close');h.w.document.querySelector('#tracking-id').value='ord-guessed';
  h.w.document.querySelector('#tracking-form').dispatchEvent(new h.w.Event('submit',{cancelable:true}));
  await settle(()=>h.w.document.querySelector('#login-dialog').hasAttribute('open'));
  assert.match(h.w.document.querySelector('#login-message').textContent,/view your order/);
 }finally{h.dom.window.close();}
});
test('verified session sends CSRF; logout clears private tracking and recent IDs',async()=>{
 const h=setup({user:{id:'alice',name:'<img src=x onerror=alert(1)>'}});try{
  await settle(()=>h.w.document.querySelector('[data-add]'));assert.equal(h.w.document.querySelector('#account-name img'),null);
  h.click('[data-add]');h.submit();await settle(()=>h.w.document.querySelector('.order-card'));
  assert.equal(h.posts[0].headers['X-CSRF-Token'],'server-csrf');assert.ok(h.w.localStorage.getItem('partstream.recent.user.alice'));
  h.click('#sign-out');await settle(()=>h.w.PartStreamAuth.user===null);
  assert.equal(h.w.document.querySelector('.order-card'),null);assert.equal(h.w.document.querySelector('#tracking-id').value,'');
  assert.equal(h.w.document.querySelector('#recent-orders').textContent,'');
 }finally{h.dom.window.close();}
});
test('provider return retains cart without auto-submitting and removes callback marker',async()=>{
 const h=setup({user:{id:'alice',name:'Alice'},success:true,savedCart:[{part_id:'PART-0005',quantity:2,needed_by:'2030-01-15T12:00'}]});try{
  await settle(()=>h.w.document.querySelector('.cart-line'));await h.w.PartStreamAuth.ready;
  assert.equal(h.posts.length,0);assert.equal(h.w.document.querySelector('[data-field=quantity]').value,'2');
  assert.equal(h.w.location.search,'');assert.equal(h.w.localStorage.getItem('access_token'),null);
 }finally{h.dom.window.close();}
});
test('auth outage leaves catalog available but never silently submits anonymously',async()=>{
 const h=setup({unavailable:true});try{
  await settle(()=>h.w.document.querySelector('[data-add]'));h.click('[data-add]');h.submit();
  await settle(()=>!h.w.document.querySelector('#checkout-error').hidden);
  assert.match(h.w.document.querySelector('#checkout-error').textContent,/temporarily unavailable/);assert.equal(h.posts.length,0);
 }finally{h.dom.window.close();}
});
