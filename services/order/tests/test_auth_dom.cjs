const {test}=require('node:test');
const assert=require('node:assert/strict');
const {setup,eventually}=require('./ui_fixture');

test('anonymous browsing works; adding a part and tracking request real login',async t=>{
 const h=setup({user:null});t.after(()=>h.dom.window.close());await eventually(()=>h.doc.querySelector('[data-add]'));h.click('[data-add]');
 await eventually(()=>h.doc.querySelector('#login-dialog').open);
 assert.equal(h.doc.querySelectorAll('.cart-line').length,0);assert.equal(h.posts.length,0);
 assert.equal(h.doc.querySelector('#login-providers a').getAttribute('href'),'/auth/login/google');
 assert.ok(h.w.sessionStorage.getItem('partstream.selected-part'));h.click('#login-close');
 h.input('#tracking-id','ord-guessed');h.doc.querySelector('#tracking-form').dispatchEvent(new h.w.Event('submit',{cancelable:true}));
 await eventually(()=>h.doc.querySelector('#login-dialog').open);assert.match(h.doc.querySelector('#login-message').textContent,/view your order/);
});
test('session CSRF is sent and sign-out clears private cart, plans, tracking and recent IDs',async t=>{
 const h=setup({user:{id:'alice',name:'<img src=x onerror=alert(1)>'}});t.after(()=>h.dom.window.close());
 await eventually(()=>h.doc.querySelector('[data-add]'));assert.equal(h.doc.querySelector('#account-name img'),null);
 await h.add();await h.compare();await h.confirm();assert.equal(h.posts[0].headers['X-CSRF-Token'],'csrf-from-server');
 assert.ok(h.w.localStorage.getItem('partstream.recent.user.alice'));
 await h.add();await h.compare();h.click('#sign-out');await eventually(()=>h.w.PartStreamAuth.user===null);
 assert.equal(h.doc.querySelector('.order-card'),null);assert.equal(h.doc.querySelector('#tracking-id').value,'');
 assert.equal(h.doc.querySelector('#recent-orders').textContent,'');assert.equal(h.doc.querySelectorAll('.cart-line').length,0);
 assert.equal(h.doc.querySelector('#comparison').hidden,true);
});
test('Google return restores selected catalog part without adding, comparing or ordering',async t=>{
 const h=setup({url:'http://ui.test/?auth=success#order-builder',session:{'partstream.selected-part':JSON.stringify('PART-0005')}});t.after(()=>h.dom.window.close());
 await eventually(()=>h.doc.querySelector('[data-add="PART-0005"]'));
 assert.equal(h.doc.querySelector('#catalog-search').value,'PART-0005');assert.equal(h.posts.length,0);assert.equal(h.compares.length,0);
 assert.equal(h.doc.querySelectorAll('.cart-line').length,0);assert.equal(h.w.location.search,'');
});
test('auth outage leaves browsing available and cannot create a list anonymously',async t=>{
 const h=setup({unavailable:true,user:null});t.after(()=>h.dom.window.close());await eventually(()=>h.doc.querySelector('[data-add]'));h.click('[data-add]');
 await eventually(()=>!h.doc.querySelector('#checkout-error').hidden);assert.match(h.doc.querySelector('#checkout-error').textContent,/temporarily unavailable/);
 assert.equal(h.posts.length,0);assert.equal(h.compares.length,0);assert.equal(h.doc.querySelectorAll('.cart-line').length,0);
});
test('disabled authentication cannot silently bypass sign-in for sourcing',async t=>{
 const h=setup({enabled:false,user:null});t.after(()=>h.dom.window.close());await eventually(()=>h.doc.querySelector('[data-add]'));h.click('[data-add]');
 await eventually(()=>!h.doc.querySelector('#checkout-error').hidden);assert.match(h.doc.querySelector('#checkout-error').textContent,/Sign-in is not enabled/);
 assert.equal(h.posts.length,0);
});
