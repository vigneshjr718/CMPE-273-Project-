const {test}=require('node:test');
const assert=require('node:assert/strict');
const {setup,eventually}=require('./ui_fixture');

test('public catalog uses server search/pagination and adds/removes real parts without orders',async t=>{
 const h=setup();t.after(()=>h.dom.window.close());
 await eventually(()=>h.doc.querySelectorAll('.product-card').length===12);
 h.click('#load-more-parts');await eventually(()=>h.doc.querySelectorAll('.product-card').length===24);
 h.input('#catalog-search','PART-0002');await eventually(()=>h.doc.querySelectorAll('.product-card').length===1);
 await h.add();assert.equal(h.doc.querySelector('#cart-count').textContent,'1');
 h.click('[data-remove="0"]');assert.equal(h.doc.querySelector('#cart-empty').hidden,false);assert.equal(h.posts.length,0);
 assert.ok(h.requests.some(r=>r.url.includes('search=PART-0002')));
});
test('comparison is deliberate and confirmation submits only stored plan references',async t=>{
 const h=setup();t.after(()=>h.dom.window.close());await eventually(()=>h.doc.querySelector('[data-add]'));
 await h.add();await h.add('PART-0003');h.input('[data-index="1"][data-field="quantity"]','2');
 assert.equal(h.compares.length,0);await h.compare();assert.equal(h.posts.length,0);
 assert.equal(h.doc.querySelectorAll('.plan-card').length,3);assert.equal(h.doc.querySelector('#confirm-order').disabled,true);
 await h.confirm();assert.deepEqual(Object.keys(h.posts[0].body).sort(),['option_id','plan_id']);
 assert.equal(h.compares[0].lines[1].quantity,2);assert.equal(h.doc.querySelectorAll('.tracking-line').length,2);
 assert.equal(h.doc.querySelector('.technical-details').open,false);
 await h.add();assert.equal(h.doc.querySelector('#submit-order').disabled,false);await h.compare();await h.confirm();
 await eventually(()=>h.posts.length===2);assert.notEqual(h.posts[0].key,h.posts[1].key);
});
test('lost confirmation reply preserves same body and key without creating a second order',async t=>{
 const h=setup({failNext:true});t.after(()=>h.dom.window.close());await eventually(()=>h.doc.querySelector('[data-add]'));
 await h.add();await h.compare();h.click('[data-option="cheapest_flexible"]');h.click('#confirm-order');
 await eventually(()=>!h.doc.querySelector('#checkout-error').hidden);
 assert.equal(h.doc.querySelectorAll('.cart-line').length,1);assert.equal(h.doc.querySelector('#submit-order').disabled,true);
 assert.match(h.doc.querySelector('#confirm-order').textContent,/Retry/);h.click('#confirm-order');
 await eventually(()=>h.doc.querySelector('.order-card'));assert.equal(h.posts.length,2);
 assert.equal(h.posts[0].key,h.posts[1].key);assert.deepEqual(h.posts[0].body,h.posts[1].body);assert.equal(h.server.orders.size,1);
});
test('uncertain cancellation remains visibly pending',async t=>{
 const h=setup({uncertain:true});t.after(()=>h.dom.window.close());await eventually(()=>h.doc.querySelector('[data-add]'));
 await h.add();await h.compare();await h.confirm();
 assert.equal(h.doc.querySelector('.tracking-line .status-badge').textContent,'Checking cancellation');
 assert.match(h.doc.querySelector('.line-message').textContent,/waiting for confirmation/);
 assert.equal(h.doc.querySelector('.order-card h3').textContent,'We’re checking an issue');
});
test('seller markup is escaped in tracking',async t=>{
 const h=setup({maliciousSeller:'<img src=x onerror="alert(1)">'});t.after(()=>h.dom.window.close());await eventually(()=>h.doc.querySelector('[data-add]'));
 await h.add();await h.compare();await h.confirm();assert.equal(h.doc.querySelectorAll('#order-result img').length,0);
 assert.match(h.doc.querySelector('.delivery-grid').textContent,/<img src=x/);
});
