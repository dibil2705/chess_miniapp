const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const {execFileSync} = require('node:child_process');
const TournamentElo = require('../assets/tournament-elo.js');
const TournamentRatings = require('../assets/tournament-ratings.js');
const ChessSwiss = require('../assets/tournament-swiss.js');
const root = path.resolve(__dirname, '..');

function readPage(file){
  const nodes = new Map();
  function node(){ return {innerHTML:'',textContent:'',children:[],classList:{add(){},remove(){},toggle(){}},addEventListener(){},setAttribute(){},appendChild(child){this.children.push(child);},replaceChildren(){this.children=[];}}; }
  const document = {getElementById(id){if(!nodes.has(id))nodes.set(id,node());return nodes.get(id);},createElement:node,querySelectorAll(){return [];},addEventListener(){},body:node()};
  const context = vm.createContext({document,window:{},ChessSwiss,TournamentElo,TournamentRatings});
  const html = fs.readFileSync(path.join(root,file),'utf8');
  const script = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map(match=>match[1]).join('\n');
  vm.runInContext(script,context);
  return {context,nodes};
}

test('December group newcomers start at 1500 even with an established rating elsewhere', () => {
  const {context} = readPage('tournament-2026-12-05.html');
  const data = vm.runInContext('tournamentData',context);
  const get = (group,name) => TournamentElo.calculateElo(data[group]).get(name);
  assert.equal(get('amateurs','Михаил Акопян').before,1500);
  assert.equal(get('beginners','Дигилевич Радомир').before,1500);
  assert.equal(get('beginners','Алексей Ковалев').before,1500);
  assert.equal(get('beginners','Нестерова Екатерина').before,1500);
  assert.equal(get('amateurs','Михаил Сорокин').before,TournamentRatings.initialRatings['2026-12-05'].amateurs['Михаил Сорокин']);
  assert.ok(get('amateurs','Михаил Сорокин').before > 1700);
  const leaders = TournamentRatings.leaderboards;
  assert.ok(leaders.kids.find(player=>player.name==='Михаил Акопян').rating > 1600);
  assert.equal(leaders.amateurs.find(player=>player.name==='Михаил Акопян').rating,get('amateurs','Михаил Акопян').after);
  assert.equal(leaders.beginners.find(player=>player.name==='Дигилевич Радомир').rating,get('beginners','Дигилевич Радомир').after);
});

test('rating history and all tournament pages use the same generated history and formula', () => {
  execFileSync(process.execPath,[path.join(root,'scripts/update-tournament-ratings.cjs'),'--check']);
  const files = fs.readdirSync(root).filter(file => /^tournament-\d{4}-\d{2}-\d{2}\.html$/.test(file));
  for (const file of files){
    const {context,nodes} = readPage(file);
    const data = vm.runInContext('tournamentData',context);
    for (const [key,category] of Object.entries(data)){
      assert.equal(category.initialRatings,TournamentRatings.initialRatings[file.slice(11,21)][key]);
      vm.runInContext(`activeCategory = '${key}'; renderCategory()`,context);
      assert.ok(nodes.get('categoryContent').innerHTML.includes('<table>'));
    }
  }
});

test('leaderboard navigation renders all three independently sorted groups', () => {
  const {context,nodes} = readPage('tournament-leaders.html');
  const index = fs.readFileSync(path.join(root,'tournament-results.html'),'utf8');
  assert.ok(index.includes('href="tournament-leaders.html"'));
  for (const [group,players] of Object.entries(TournamentRatings.leaderboards)){
    vm.runInContext(`renderLeaders('${group}')`,context);
    const rows = nodes.get('ratingRows').children;
    assert.equal(rows.length,players.length);
    const names = new Set(players.map(player=>player.name));
    assert.equal(names.size,players.length);
    for (let i=0;i<rows.length;i++){
      assert.equal(rows[i].children[1].textContent,players[i].name);
      assert.equal(rows[i].children[2].textContent,players[i].rating);
      if(i)assert.ok(players[i-1].rating >= players[i].rating);
    }
  }
});
