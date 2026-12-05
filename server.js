const http=require('http');const {WebSocketServer}=require('ws');
const rooms=new Map();let nid=1;
const srv=http.createServer((q,s)=>{s.writeHead(200,{'content-type':'text/plain','access-control-allow-origin':'*'});s.end('relay ok rooms='+rooms.size)});
const wss=new WebSocketServer({server:srv,maxPayload:8192});
const send=(w,o)=>{if(w.readyState===1)w.send(JSON.stringify(o))};
wss.on('connection',ws=>{
  ws.id='p'+(nid++)+Math.random().toString(36).slice(2,6);ws.room=null;ws.pres={};ws.alive=true;
  ws.on('pong',()=>ws.alive=true);
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch(e){return}
    if(m.t==='join'&&typeof m.room==='string'&&!ws.room){
      const name=m.room.slice(0,60);let r=rooms.get(name);if(!r){r=new Set();rooms.set(name,r)}
      if(r.size>=12){send(ws,{t:'full'});return}
      ws.room=name;r.add(ws);
      send(ws,{t:'hello',me:ws.id,peers:[...r].filter(x=>x!==ws).map(x=>({peer:x.id,d:x.pres}))});
      for(const x of r)if(x!==ws)send(x,{t:'pres',peer:ws.id,d:ws.pres});
    }else if(!ws.room)return;
    else if(m.t==='pres'&&m.d&&typeof m.d==='object'){
      ws.pres=m.d;for(const x of rooms.get(ws.room))if(x!==ws)send(x,{t:'pres',peer:ws.id,d:m.d});
    }else if(m.t==='emit'&&typeof m.type==='string'){
      for(const x of rooms.get(ws.room))if(x!==ws)send(x,{t:'ev',type:m.type.slice(0,20),peer:ws.id,d:m.d});
    }
  });
  ws.on('close',()=>{
    const r=ws.room&&rooms.get(ws.room);if(!r)return;r.delete(ws);
    for(const x of r)send(x,{t:'left',peer:ws.id});
    if(!r.size)rooms.delete(ws.room);
  });
});
setInterval(()=>{for(const w of wss.clients){if(!w.alive){w.terminate();continue}w.alive=false;w.ping()}},25000);
srv.listen(process.env.PORT||8080,()=>console.log('listening'));
