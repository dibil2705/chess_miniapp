const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, '../script.js'), 'utf8');
const firstPuzzle = {
  url:'https://example.test/first', title:'First',
  fen:'1q2k1r1/R3P3/5n2/4R3/2Q5/8/7K/8 w - - 0 1',
  pgn:'1. Qf7+ Kxf7 2. e8=Q# *'
};
const secondPuzzle = {
  url:'https://example.test/second', title:'Second',
  fen:'7k/8/5KQ1/8/8/8/8/8 w - - 0 1', pgn:'1. Qg7# *'
};

function makeElement(){
  const classes = new Set();
  const element = {
    children:[], dataset:{}, style:{setProperty(){}},
    className:'', classList:{add(...items){items.forEach(item=>classes.add(item));},remove(...items){items.forEach(item=>classes.delete(item));},toggle(item,enabled){if(enabled)classes.add(item);else classes.delete(item);},contains(item){return classes.has(item);}},
    addEventListener(){},setAttribute(){},removeAttribute(){},appendChild(child){this.children.push(child);},append(...children){this.children.push(...children);},prepend(child){this.children.unshift(child);},
    querySelector(){return null;},querySelectorAll(selector){
      const all = this.children.flatMap(child=>[child,...child.querySelectorAll(selector)]);
      return all.filter(child=>child.className?.split(' ').includes(selector.slice(1)));
    }
  };
  Object.defineProperty(element,'innerHTML',{set(){this.children=[];},get(){return '';}});
  return element;
}

function loadApp(fetcher){
  const storage=new Map(), elements=new Map();
  const document={
    getElementById(id){if(!elements.has(id))elements.set(id,makeElement());return elements.get(id);},
    querySelector(){return null;},querySelectorAll(){return [];},createElement:makeElement,
    documentElement:makeElement(),body:makeElement(),addEventListener(){}
  };
  const context=vm.createContext({document,window:{addEventListener(){},removeEventListener(){}},navigator:{},
    localStorage:{getItem:key=>storage.get(key)||null,setItem:(key,value)=>storage.set(key,value)},
    console:{warn(){},error(){}},fetch:fetcher,AbortController,setTimeout,clearTimeout,setInterval:()=>1,clearInterval(){}});
  vm.runInContext(source.replace(/\nbootstrapApp\(\);\s*$/,'\n'),context);
  const run=code=>vm.runInContext(code,context);
  return {run,context,elements};
}

const response = data=>({ok:true,json:async()=>data});

test('real SAN solution loads a non-empty board before a single attempt is recorded', async()=>{
  const app=loadApp(async()=>response(firstPuzzle));
  assert.equal(await app.run('fetchRandomPuzzle()'),true);
  assert.equal(app.run('getQuotaInfo().state.started'),1);
  assert.equal(app.run('puzzleSolutionMoves.length'),3);
  assert.equal(app.run("boardEl.querySelectorAll('.piece').length"),9);
  assert.equal(app.run('puzzleLoading'),false);
});

test('repeated positions, even with a different URL, never consume another attempt', async()=>{
  let puzzle=firstPuzzle;
  const app=loadApp(async()=>response(puzzle));
  assert.equal(await app.run('fetchRandomPuzzle()'),true);
  app.run('activateBonusTasks(); puzzleSolved=true; puzzleLoadedAt=0;');
  puzzle={...firstPuzzle,url:'https://example.test/duplicate'};
  assert.equal(await app.run('fetchRandomPuzzle()'),false);
  assert.equal(app.run('getQuotaInfo().state.started'),1);
  assert.equal(app.run('puzzleData.url'),firstPuzzle.url);
  assert.equal(app.run('puzzleSolved'),true);
  puzzle=secondPuzzle;
  assert.equal(await app.run('fetchRandomPuzzle()'),true);
  assert.equal(app.run('getQuotaInfo().state.started'),2);
});

test('network failure and invalid positions or PGN leave the attempt unused', async()=>{
  for(const candidate of [null,{fen:'8/8/8/8/8/8/8/8 w - - 0 1',pgn:'1. Qg7#'}, {...firstPuzzle,pgn:'1. Zz9'}]){
    const app=loadApp(async()=>{if(!candidate)throw new Error('offline');return response(candidate);});
    assert.equal(await app.run('fetchRandomPuzzle()'),false);
    assert.equal(app.run('getQuotaInfo().state.started'),0);
    assert.equal(app.run('puzzleData'),null);
    assert.equal(app.run('puzzleBtn.disabled'),false);
  }
});

test('a different daily puzzle can replace repeated random results', async()=>{
  let useDaily = false;
  const app = loadApp(async url => response(useDaily && !url.includes('/random') ? secondPuzzle : firstPuzzle));
  assert.equal(await app.run('fetchRandomPuzzle()'),true);
  app.run('activateBonusTasks(); puzzleSolved=true; puzzleLoadedAt=0;');
  useDaily = true;
  assert.equal(await app.run('fetchRandomPuzzle()'),true);
  assert.equal(app.run('getQuotaInfo().state.started'),2);
  assert.equal(app.run('puzzleData.url'),secondPuzzle.url);
});

test('an invalid cloud position cannot overwrite a playable saved puzzle', async()=>{
  const app = loadApp(async()=>response(firstPuzzle));
  assert.equal(await app.run('fetchRandomPuzzle()'),true);
  app.run("applyCloudState({puzzle:{puzzleData:{fen:'8/8/8/8/8/8/8/8 w - - 0 1'},boardFen:'8/8/8/8/8/8/8/8 w - - 0 1'}})");
  assert.equal(app.run('getStoredPuzzleState().puzzleData.url'),firstPuzzle.url);
});

test('render failure does not consume quota and a previously broken slot can recover', async()=>{
  const app=loadApp(async()=>response(secondPuzzle));
  app.run('const originalRender=render; render=()=>false;');
  assert.equal(await app.run('fetchRandomPuzzle()'),false);
  assert.equal(app.run('getQuotaInfo().state.started'),0);
  app.run('render=originalRender; recordPuzzleStart();');
  assert.equal(await app.run('fetchRandomPuzzle()'),true);
  assert.equal(app.run('getQuotaInfo().state.started'),1);
  assert.equal(app.run("boardEl.querySelectorAll('.piece').length"),3);
});

test('concurrent requests are ignored while the first puzzle is loading',async()=>{
  let release;
  const app=loadApp(()=>new Promise(resolve=>{release=()=>resolve(response(secondPuzzle));}));
  const pending=app.run('fetchRandomPuzzle()');
  assert.equal(await app.run('fetchRandomPuzzle()'),false);
  release();
  assert.equal(await pending,true);
  assert.equal(app.run('getQuotaInfo().state.started'),1);
});
