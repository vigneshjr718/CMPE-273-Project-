/* Controlled public gateway fixtures; these do not stand in for deployed acceptance. */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {JSDOM} = require('jsdom');
const web = path.join(__dirname, '../web');
const catalog = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/catalog.json'))).items;
const html = fs.readFileSync(path.join(web, 'index.html'), 'utf8');
const scripts = ['model.js', 'auth.js', 'app.js'].map(n => fs.readFileSync(path.join(web, n), 'utf8'));
const eventually = async predicate => {
  for (let i=0;i<250;i++) { if (predicate()) return; await new Promise(r=>setTimeout(r,3)); }
  assert.fail('UI condition did not settle');
};
const json = (data, status=200) => new Response(JSON.stringify(data), {status});
function setup(options={}) {
  const dom = new JSDOM(html, {url: options.url || 'http://ui.test/', runScripts:'outside-only', pretendToBeVisual:true});
  const w=dom.window, doc=w.document;
  const state={ user: {id:'alice',name:'Alice'}, ...options };
  const requests=[], posts=[], compares=[];
  const server=options.server || {plans:new Map(), orders:new Map(), byKey:new Map()};
  w.matchMedia=()=>({matches:true}); w.HTMLElement.prototype.scrollIntoView=()=>{};
  for (const [k,v] of Object.entries(options.session || {})) w.sessionStorage.setItem(k,v);
  for (const [k,v] of Object.entries(options.local || {})) w.localStorage.setItem(k,v);
  w.fetch=async(url, opts={})=>{
    requests.push({url,opts});
    if(url==='/auth/session') {
      if(state.unavailable) throw Error('offline');
      return json({enabled:state.enabled ?? true,user:state.user,providers:['google'],csrf_token:state.user?'csrf-from-server':null});
    }
    if(url==='/auth/logout') { assert.equal(opts.headers['X-CSRF-Token'],'csrf-from-server'); state.user=null; return json({}); }
    if(url.startsWith('/api/catalog?')) {
      if(state.catalogError) return json({},503);
      const query=new URL(url,'http://ui.test').searchParams;
      const search=query.get('search')?.toLowerCase() || '', category=query.get('category');
      const matches=catalog.filter(p=>(!category || p.category===category) && `${p.part_id} ${p.name}`.toLowerCase().includes(search));
      const offset=Number(query.get('offset')), limit=Number(query.get('limit'));
      return json({items:matches.slice(offset,offset+limit),has_more:offset+limit<matches.length,limit,offset,incomplete:!!state.catalogIncomplete});
    }
    if(url==='/api/sourcing/compare') {
      assert.ok(state.user); assert.equal(opts.headers['X-CSRF-Token'],'csrf-from-server');
      const body=JSON.parse(opts.body); compares.push(body);
      if(state.compareError) return json({code:'SELLER_UNAVAILABLE',message:'Unavailable'},503);
      const policies=['fastest_by_deadline','cheapest_by_deadline','cheapest_flexible'];
      const planId=`plan-${server.plans.size+1}`;
      const option=id=>{
        const lines=body.lines.map(line=>{
          const policy=id==='custom'?body.line_policies[line.client_line_id]:id;
          const index=policies.indexOf(policy);
          const unavailable=state.noOffers || (policy!=='cheapest_flexible' && !line.hard_deadline);
          return {...line,policy,seller_id:unavailable?null:`seller-${index+1}`,unit_price_cents:unavailable?null:[12000,8500,6000][index],currency:'USD',estimated_delivery_at:unavailable?null:new Date(Date.now()+[1,3,8][index]*86400000).toISOString(),reason_code:unavailable?'NO_OFFER_BEFORE_DEADLINE':null};
        });
        const complete=lines.every(l=>l.seller_id);
        return {option_id:id,policy:id,complete,currency:'USD',lines,parts_subtotal_cents:complete?lines.reduce((n,l)=>n+l.quantity*l.unit_price_cents,0):null,all_parts_eta:complete?lines.map(l=>l.estimated_delivery_at).sort().at(-1):null};
      };
      const data={plan_id:planId,expires_at:new Date(Date.now()+(state.ttl ?? 300000)).toISOString(),comparison_incomplete:!!state.incomplete,options:[...policies.map(option),...(body.line_policies?[option('custom')]:[])]};
      server.plans.set(planId,data); return json(data);
    }
    if(url==='/api/orders') {
      assert.ok(state.user); const body=JSON.parse(opts.body), key=opts.headers['Idempotency-Key'];
      posts.push({body,key,headers:opts.headers});
      if(state.postError) return json({code:state.postError,message:'Options changed'},state.postStatus || 409);
      let id=server.byKey.get(key);
      if(!id) {
        id=`ord-ui-${server.orders.size+1}`;
        const plan=server.plans.get(body.plan_id);
        server.orders.set(id,plan.options.find(o=>o.option_id===body.option_id)); server.byKey.set(key,id);
      }
      if(state.failNext) { state.failNext=false; throw TypeError('Reply lost after commit'); }
      return json({order_id:id,status:'ACCEPTED'},202);
    }
    if(url.startsWith('/api/status/orders/')) {
      const id=url.split('/').at(-1), option=server.orders.get(id);
      if(!option)return json({},404);
      return json({order_id:id,status:state.uncertain?'RECONCILIATION_REQUIRED':'RESERVED',flags:{terminal:true},lines:option.lines.map((l,i)=>({...l,line_id:`line-${i}`,needed_by:l.preferred_by,status:state.uncertain?'CANCELLATION_PENDING':'RESERVED',reason:state.uncertain?'AWAITING_TERMINAL_FENCE':null,selected_seller:state.uncertain?null:{seller_id:state.maliciousSeller || l.seller_id,unit_price_cents:l.unit_price_cents,estimated_delivery_at:l.estimated_delivery_at}}))});
    }
    throw Error('Unexpected URL '+url);
  };
  scripts.forEach(s=>w.eval(s));
  const click=selector=>{const el=doc.querySelector(selector);assert.ok(el,selector);el.click();};
  const input=(selector,value,type='input')=>{const el=doc.querySelector(selector);assert.ok(el,selector);el.value=value;el.dispatchEvent(new w.Event(type,{bubbles:true}));};
  const submit=()=>doc.querySelector('#order-form').dispatchEvent(new w.Event('submit',{bubbles:true,cancelable:true}));
  const add=async(id='PART-0002')=>{const count=doc.querySelectorAll('.cart-line').length;click(`[data-add="${id}"]`);await eventually(()=>doc.querySelectorAll('.cart-line').length===count+1);};
  const compare=async()=>{const count=compares.length;submit();await eventually(()=>compares.length===count+1 && doc.querySelector('.plan-card'));};
  const confirm=async()=>{click('[data-option="cheapest_flexible"]');click('#confirm-order');await eventually(()=>doc.querySelector('.order-card'));};
  return {dom,w,doc,state,requests,posts,compares,server,click,input,submit,add,compare,confirm};
}
module.exports={setup,eventually};
