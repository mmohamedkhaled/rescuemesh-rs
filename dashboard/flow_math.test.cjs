const {test}=require('node:test');
const assert=require('node:assert/strict');
const m=require('./static/flow-lab.js');
test('fixed-point cost uses all six normalized signals and clamps overload',()=>{
 const b=m.bid({queue:4,promised:1,maxQueue:16,cpu:30,rtt:4,service:60,io:2,reliability:98});
 assert.deepEqual(b.components,[312500,300000,200000,300000,100000,20000]);
 assert.equal(b.cost,274125);
 const overload=m.bid({queue:100,promised:100,maxQueue:1,cpu:100,rtt:200,service:2000,io:200,reliability:0});
 assert.equal(overload.cost,1000000);
});
test('bucket, nonce, then ID order handles ties independently of input order',()=>{
 const bids=[{node:1,cost:100000,nonce:9},{node:2,cost:140000,nonce:3},{node:3,cost:180000,nonce:1}];
 assert.equal(m.winner(bids,50000).node,2);
 assert.equal(m.winner(bids,1).node,1);
 assert.equal(m.winner([...bids].reverse(),50000).node,2);
 assert.equal(m.winner([{node:2,cost:1,nonce:0},{node:1,cost:1,nonce:0}],50000).node,1);
});
test('retry, priority caps and network byte order match production rules',()=>{
 assert.deepEqual([0,1,2,3,8].map(m.retry),[1000,2000,4000,4000,4000]);
 assert.equal(m.priority(2,12,3),21320);
 assert.equal(m.priority(5,10000,1000),66600);
 assert.deepEqual(m.frame(300),{total:304,header:[0,0,1,44]});
 assert.deepEqual(m.frame(1048576).header,[0,16,0,0]);
});
test('nominal planner hazard cap and integer resource quantity preference',()=>{
 assert.equal(m.edge(5,1),1000);
 assert.equal(m.edge(5,100),2000);
 assert.equal(m.resourceCost(1700,2),29200);
 assert.equal(m.resourceCost(1700,3),28533);
});
test('request-hash selection matches wrapping u64 Rust fixtures, including five candidates',()=>{
 // These fixtures were produced by src/util.rs::mix and the src/select.rs expression in rustc.
 assert.equal(m.randomSelection([],42,8,1),null);
 assert.deepEqual(m.randomSelection([1,2,3],42,8,1),{hash:'10446142488266978424',hex:'0x90f8273f3e44b478',index:0,node:1});
 assert.equal(m.randomSelection([1,2,3,8,9],42,0,1).node,3);
 assert.equal(m.randomSelection([1,2,3,8,9],42,8,65535).hash,'3804506450222927940');
 assert.equal(m.randomSelection([1,2,3,8,9],42,8,65536).hash,'14486435440272157817');
 assert.deepEqual(m.randomSelection([1,2,3,8,9],0xffffffffffffffffn,0xffffffffffffffffn,0xffffffffn),{hash:'15736180952952192646',hex:'0xda622533edfbbe86',index:1,node:2});
});
