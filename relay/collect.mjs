// Naupact AIS relay: listens to AISStream for about a minute and writes a snapshot of
// Handysize-sized cargo ships (AIS type 70-79, 120-200 m) in the North Sea and Baltic.
// Runs on GitHub Actions; the key comes from the AISSTREAM_KEY repository secret.
import fs from 'node:fs';
const OUT = process.argv[2] || 'out';
const KEY = process.env.AISSTREAM_KEY;
if (!KEY) { console.log('No AISSTREAM_KEY secret yet, nothing to do.'); process.exit(0); }
const LISTEN_MS = +(process.env.LISTEN_MS || 170_000), KEEP_MS = 6 * 3600_000;
const BOXES = [[[48.5, -6.0], [66.6, 31.0]]]; // [lat, lon] corners: Channel to Gulf of Bothnia
const read = (f, d) => { try { return JSON.parse(fs.readFileSync(`${OUT}/${f}`, 'utf8')); } catch { return d; } };
const meta = read('meta.json', {});            // mmsi -> static data, kept between runs
// every ship's last position (not just known cargo ships): a ship's name and size arrive only every ~6 minutes,
// so positions heard before we know what the ship is are kept and matched on a later run
const pos = {};
for (const [id, p] of Object.entries(read('pos.json', {}))) if (Date.now() - p[5] < KEEP_MS) pos[id] = { mmsi: +id, lat: p[0], lon: p[1], sog: p[2], cog: p[3], hdg: p[4], ts: p[5], nav: p[6] };

const ws = new WebSocket('wss://stream.aisstream.io/v0/stream');
let n = 0;
ws.onopen = () => ws.send(JSON.stringify({ APIKey: KEY, BoundingBoxes: BOXES, FilterMessageTypes: ['PositionReport', 'ShipStaticData'] }));
ws.onerror = e => { console.error('Stream error', e.message || e); };
ws.onmessage = async ev => {
  n++;
  let m; try { m = JSON.parse(typeof ev.data === 'string' ? ev.data : await ev.data.text()); } catch { return; }
  if (m.error) { console.error('AISStream says:', m.error); process.exit(1); }
  const md = m.MetaData || {}, id = md.MMSI;
  if (!id) return;
  if (m.MessageType === 'ShipStaticData') {
    const s = m.Message.ShipStaticData, d = s.Dimension || {};
    if (s.Type >= 70 && s.Type <= 79) meta[id] = { name: (s.Name || md.ShipName || '').trim(), imo: s.ImoNumber || null, type: s.Type, len: (d.A || 0) + (d.B || 0),
      draught: s.MaximumStaticDraught || null, dest: (s.Destination || '').trim(), eta: s.Eta || null, seen: Date.now() };
  } else if (m.MessageType === 'PositionReport') {
    const p = m.Message.PositionReport;
    pos[id] = { mmsi: id, lat: p.Latitude, lon: p.Longitude, sog: p.Sog, cog: p.Cog, hdg: p.TrueHeading, nav: p.NavigationalStatus, ts: Date.now() };
  }
};
setTimeout(() => {
  try { ws.close(); } catch {}
  const ships = [];
  for (const [id, p] of Object.entries(pos)) {
    const s = meta[id];
    if (!s || s.len < 120 || s.len > 200) continue;
    // inland barges (Rhine, Dutch canals) are up to 135 m but draw only 2-4 m: a sea-going Handysize draws 5 m or more
    if (s.draught ? s.draught < 4.5 : s.len < 136) continue;
    ships.push({ ...p, name: s.name, imo: s.imo, len: s.len, draught: s.draught, dest: s.dest, eta: s.eta });
  }
  for (const [id, s] of Object.entries(meta)) if (Date.now() - s.seen > 30 * 86400_000) delete meta[id];
  fs.mkdirSync(OUT, { recursive: true });
  fs.writeFileSync(`${OUT}/ais.json`, JSON.stringify({ at: Date.now(), source: 'AISStream', ships }));
  fs.writeFileSync(`${OUT}/meta.json`, JSON.stringify(meta));
  const compact = {};
  for (const [id, p] of Object.entries(pos)) compact[id] = [+p.lat.toFixed(4), +p.lon.toFixed(4), p.sog, p.cog, p.hdg, p.ts, p.nav];
  fs.writeFileSync(`${OUT}/pos.json`, JSON.stringify(compact));
  console.log(`${n} messages, ${Object.keys(pos).length} positions held, ${Object.keys(meta).length} cargo ships known, ${ships.length} Handysize-sized in the snapshot`);
  process.exit(0);
}, LISTEN_MS);
