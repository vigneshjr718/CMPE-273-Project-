const {test}=require('node:test');
const assert=require('node:assert/strict');
const {setup,eventually}=require('./ui_fixture');
const ready=async h=>{await eventually(()=>h.doc.querySelector('[data-add]'));await h.add();};

test('P0 custom priorities request a fourth server-calculated plan and invalidate stale custom choices',async t=>{
 const h=setup();t.after(()=>h.dom.window.close());await ready(h);await h.add('PART-0003');
 h.input('[data-index="0"][data-field="hard_deadline"]','2030-01-05T12:00');await h.compare();
 assert.equal(h.doc.querySelectorAll('.plan-card').length,3);h.click('#customize-parts');
 const first=h.doc.querySelector('[data-policy]');h.input(`[data-policy="${first.dataset.policy}"]`,'fastest_by_deadline','change');
 h.click('#compare-custom');await eventually(()=>h.doc.querySelectorAll('.plan-card').length===4);
 assert.equal(Object.values(h.compares[1].line_policies).join(','),'fastest_by_deadline,cheapest_flexible');
 assert.match(h.doc.querySelector('.plan-card:last-child').textContent,/\$180.00/);assert.equal(h.posts.length,0);
 h.input(`[data-policy="${first.dataset.policy}"]`,'cheapest_flexible','change');
 assert.equal(h.doc.querySelector('#confirm-order').disabled,true);assert.equal(h.doc.querySelectorAll('.plan-card').length,3);
});
for(const options of [{incomplete:true},{noOffers:true}]) test(`incomplete comparisons cannot be confirmed ${JSON.stringify(options)}`,async t=>{
 const h=setup(options);t.after(()=>h.dom.window.close());await ready(h);await h.compare();
 assert.equal(h.doc.querySelectorAll('[data-option]:not(:disabled)').length,0);assert.equal(h.doc.querySelector('#confirm-order').disabled,true);
 assert.equal(h.posts.length,0);
});
test('plan expiry blocks confirmation and preserves cart for a new comparison',async t=>{
 const h=setup({ttl:150});t.after(()=>h.dom.window.close());await ready(h);await h.compare();h.click('[data-option="cheapest_flexible"]');
 assert.equal(h.doc.querySelector('#confirm-order').disabled,false);
 await eventually(()=>h.doc.querySelector('#confirm-order').disabled);assert.match(h.doc.querySelector('#plan-notice').textContent,/expired/);
 assert.equal(h.doc.querySelectorAll('.cart-line').length,1);assert.equal(h.posts.length,0);
});
test('changed offers require review and retain customer entries',async t=>{
 const h=setup({postError:'PLAN_CHANGED'});t.after(()=>h.dom.window.close());await ready(h);await h.compare();h.click('[data-option="cheapest_flexible"]');h.click('#confirm-order');
 await eventually(()=>!h.doc.querySelector('#checkout-error').hidden);assert.match(h.doc.querySelector('#checkout-error').textContent,/Options changed/);
 assert.equal(h.doc.querySelector('#comparison').hidden,true);assert.equal(h.doc.querySelectorAll('.cart-line').length,1);
 h.state.postError=null;await h.compare();await h.confirm();assert.notEqual(h.posts[0].key,h.posts[1].key);
});
test('uncertain confirmation survives reload and can be recovered after plan expiry',async t=>{
 const h=setup({failNext:true});t.after(()=>h.dom.window.close());await ready(h);await h.compare();h.click('[data-option="cheapest_flexible"]');h.click('#confirm-order');
 await eventually(()=>!h.doc.querySelector('#checkout-error').hidden);
 const session=Object.fromEntries(Object.keys(h.w.sessionStorage).map(k=>[k,h.w.sessionStorage.getItem(k)]));
 const saved=JSON.parse(session['partstream.confirmation.alice']);saved.plan.expires_at='2020-01-01T00:00:00Z';session['partstream.confirmation.alice']=JSON.stringify(saved);
 const h2=setup({session,server:h.server});t.after(()=>h2.dom.window.close());
 await eventually(()=>h2.doc.querySelector('#confirm-order').textContent.includes('Retry'));
 assert.equal(h2.doc.querySelector('#confirm-order').disabled,false);h2.click('#confirm-order');
 await eventually(()=>h2.doc.querySelector('.order-card'));assert.equal(h.posts[0].key,h2.posts[0].key);
 assert.deepEqual(h.posts[0].body,h2.posts[0].body);assert.equal(h.server.orders.size,1);
});
test('account switches hide another customer’s plans and restore only owned cart',async t=>{
 const h=setup();t.after(()=>h.dom.window.close());await ready(h);await h.compare();
 h.state.user={id:'bob',name:'Bob'};await h.w.PartStreamAuth.refresh();
 assert.equal(h.doc.querySelector('#comparison').hidden,true);assert.equal(h.doc.querySelectorAll('.cart-line').length,0);
 h.state.user={id:'alice',name:'Alice'};await h.w.PartStreamAuth.refresh();assert.equal(h.doc.querySelectorAll('.cart-line').length,1);
});
test('catalog unavailable and empty states can recover',async t=>{
 const h=setup({catalogError:true});t.after(()=>h.dom.window.close());await eventually(()=>!h.doc.querySelector('#catalog-error').hidden);
 h.state.catalogError=false;h.click('#reload-catalog');await eventually(()=>h.doc.querySelector('[data-add]'));
 h.input('#catalog-search','not-a-part');await eventually(()=>!h.doc.querySelector('#catalog-empty').hidden);
 assert.equal(h.doc.querySelectorAll('.product-card').length,0);
});
