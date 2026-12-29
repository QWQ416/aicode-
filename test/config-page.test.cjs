'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

async function runPage(failingProvider = false) {
  const html = fs.readFileSync(path.join(__dirname, '../src/config.html'), 'utf8');
  assert.match(html, /class="hero"/);
  assert.match(html, /class="table-shell" role="region"/);
  assert.match(html, /<table class="model-table" role="table"/);
  assert.match(html, /class="table-shell" role="region" aria-label="模型列表" tabindex="0"/);
  assert.match(html, /<tbody id="rows" role="rowgroup"><\/tbody>/);
  assert.match(html, /\.model-table tbody tr \{ display: block/);
  assert.match(html, /\.model-table tbody \{ display: grid/);
  assert.match(html, /\.table-shell \{ overflow: visible/);
  assert.match(html, /@media \(max-width: 680px\)/);
  assert.match(html, /prefers-reduced-motion/);
  for (const id of ['reload','save','selectAll','status','fallback','maxSwitches','preChatEnabled','teamChatEnabled','chatMaxRounds','assignments','rows']) {
    assert.match(html, new RegExp(`id="${id}"`), `preserved config control: ${id}`);
  }
  const script = html.match(/<script>([\s\S]*?)<\/script>/)?.[1];
  assert(script, 'inline config page script exists');
  const elements = new Map();
  const element = id => {
    if (!elements.has(id)) elements.set(id, {textContent:'',innerHTML:'',value:'',checked:false,onclick:null});
    return elements.get(id);
  };
  const invoked = [];
  const calls = [];
  const savedPayloads = [];
  const rowNodes = [0].map(index => ({
    dataset:{index:String(index)},
    querySelector: selector => selector === '.enabled'
      ? {checked:index === 0}
      : selector === '.priority'
        ? {value:index === 0 ? '80' : '30'}
        : {selectedOptions:index === 0 ? [{value:'coordinator'}] : []}
  }));
  const document = {
    querySelector: selector => element(selector),
    querySelectorAll: selector => selector === '#rows tr' ? rowNodes : []
  };
  const aicode = {
    invoke: async (handler, args) => {
      invoked.push(handler);
      if (handler === 'ui.getModelPool') return {pool:{modelPool:[],fallbackEnabled:true,maxModelSwitches:2},assignments:{}};
      if (handler === 'ui.saveModelPool') { savedPayloads.push(args); return {pool:args,assignments:{}}; }
      throw new Error(`unexpected invoke ${handler}`);
    },
    model: {
      listProviders: async () => ({providers:[
        {id:'provider-ok',name:'Available',enabled:true,hasKey:true,isPlugin:false},
        {id:'provider-fails',name:'Offline',enabled:true,hasKey:true,isPlugin:false}
      ]}),
      listModels: async providerId => {
        calls.push(providerId);
        if (failingProvider && providerId === 'provider-fails') throw Object.assign(new Error('simulated provider catalog failure'),{code:'PROVIDER_OFFLINE'});
        return {providerId,models:[{id:'model-tools',displayName:'Tools Model',contextTokens:64000,supportsTools:true,supportsVision:false,supportsReasoning:true}]};
      }
    }
  };
  vm.runInNewContext(script,{document,aicode,Promise,Array,Set,String,Number,Math,console});
  await new Promise(resolve=>setTimeout(resolve,5));
  return {elements,invoked,calls,savedPayloads};
}

(async()=>{
  const ok=await runPage(false);
  assert.deepEqual(ok.calls,['provider-ok','provider-fails']);
  assert.match(ok.elements.get('#rows').innerHTML,/model-tools/);
  assert.match(ok.elements.get('#rows').innerHTML,/class="capabilities"/);
  assert.match(ok.elements.get('#rows').innerHTML,/class="capability primary">工具/);
  assert.match(ok.elements.get('#rows').innerHTML,/class="roles" multiple size="3"/);
  for (const label of ['启用','供应商','模型','能力','优先级','角色范围']) {
    assert.match(ok.elements.get('#rows').innerHTML,new RegExp(`data-label="${label}"`),`mobile model card field: ${label}`);
  }
  assert.match(ok.elements.get('#rows').innerHTML,/role="row"/);
  assert.match(ok.elements.get('#rows').innerHTML,/role="cell"/);
  assert.match(ok.elements.get('#rows').innerHTML,/aria-label="Tools Model 启用"/);
  assert.match(ok.elements.get('#rows').innerHTML,/aria-label="Tools Model 优先级"/);
  assert.match(ok.elements.get('#assignments').innerHTML,/class="assignment"/);
  assert.match(ok.elements.get('#status').textContent,/发现 2 个模型/);
  assert(ok.invoked.includes('ui.getModelPool'));
  ok.elements.get('#fallback').checked=false;
  ok.elements.get('#maxSwitches').value='4';
  ok.elements.get('#preChatEnabled').checked=false;
  ok.elements.get('#teamChatEnabled').checked=true;
  ok.elements.get('#chatMaxRounds').value='12';
  await ok.elements.get('#save').onclick();
  const payload=ok.savedPayloads[0];
  assert.equal(payload.modelPool.length,1);
  assert.equal(payload.modelPool[0].enabled,true);
  assert.equal(payload.modelPool[0].priority,80);
  assert.equal(payload.modelPool[0].roles.join(','),'coordinator');
  assert.equal(payload.fallbackEnabled,false);
  assert.equal(payload.maxModelSwitches,4);
  assert.equal(payload.preChatEnabled,false);
  assert.equal(payload.teamChatEnabled,true);
  assert.equal(payload.chatMaxRounds,12);
  ok.elements.get('#chatMaxRounds').value='0';
  await ok.elements.get('#save').onclick();
  assert.equal(ok.savedPayloads[1].chatMaxRounds,0);
  assert.equal(ok.elements.get('#status').textContent,'配置已保存');
  const partial=await runPage(true);
  assert.match(partial.elements.get('#rows').innerHTML,/model-tools/);
  assert.match(partial.elements.get('#status').textContent,/1 个供应商目录读取失败/);
  console.log('PASS config page reads model providers directly and retains partial catalog results');
})().catch(error=>{console.error(error.stack||error);process.exitCode=1;});
