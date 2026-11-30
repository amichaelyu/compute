// Photoreal GPU cards for the Fleet view, rendered with three.js: physically based metals lit by a
// studio environment, real fin and fan geometry, heat glowing between the fins, a soft contact
// shadow. One shared renderer draws every card in turn and copies it onto the card's own 2D
// canvas, so a page of cards uses a single WebGL context. Loaded only with the Fleet view.

import * as THREE from "three";
import { RoomEnvironment } from "three/examples/jsm/environments/RoomEnvironment.js";
import { RoundedBoxGeometry } from "three/examples/jsm/geometries/RoundedBoxGeometry.js";

export type Cooler = "passive" | "blower" | "fans";

/** What a card shows; updated as samples arrive. */
export interface CardState {
  kind: Cooler;
  model: string;
  /** 0-1: GPU utilisation (heat glow, light strip). */
  load: number;
  /** 0-1: power against a big card flat out (fan speed). */
  spin: number;
  /** The user's colour, any CSS colour. */
  color: string;
  /** Staging: drawn as a ghost; idle: fans stopped. */
  ghost: boolean;
  idle: boolean;
  hover: boolean;
  /** Phase so cards don't sway in step. */
  phase: number;
}

// ---------------------------------------------------------------- shared renderer

let renderer: THREE.WebGLRenderer | null = null;
let envMap: THREE.Texture | null = null;

function shared(): THREE.WebGLRenderer | null {
  if (renderer) return renderer;
  try {
    const r = new THREE.WebGLRenderer({ antialias: true, alpha: true, powerPreference: "low-power" });
    r.toneMapping = THREE.AgXToneMapping;
    r.toneMappingExposure = 1.15;
    r.outputColorSpace = THREE.SRGBColorSpace;
    r.shadowMap.enabled = true;
    r.shadowMap.type = THREE.PCFShadowMap;
    r.setClearColor(0x000000, 0);
    const pmrem = new THREE.PMREMGenerator(r);
    envMap = pmrem.fromScene(new RoomEnvironment(), 0.03).texture;
    pmrem.dispose();
    renderer = r;
  } catch {
    renderer = null;
  }
  return renderer;
}

export function webglAvailable(): boolean {
  return shared() !== null;
}

// ---------------------------------------------------------------- textures

const textures = new Map<string, THREE.Texture>();

function canvasTexture(key: string, w: number, h: number, draw: (c: CanvasRenderingContext2D) => void, color = true): THREE.Texture {
  const hit = textures.get(key);
  if (hit) return hit;
  const cv = document.createElement("canvas");
  cv.width = w;
  cv.height = h;
  draw(cv.getContext("2d")!);
  const t = new THREE.CanvasTexture(cv);
  if (color) t.colorSpace = THREE.SRGBColorSpace;
  t.anisotropy = 8;
  textures.set(key, t);
  return t;
}

/** Brushed-metal grain: fine horizontal streaks, for roughness. */
function brushed(): THREE.Texture {
  return canvasTexture(
    "brushed",
    512,
    512,
    (c) => {
      c.fillStyle = "#808080";
      c.fillRect(0, 0, 512, 512);
      for (let i = 0; i < 2600; i++) {
        const y = Math.random() * 512;
        const v = 100 + Math.random() * 60;
        c.strokeStyle = `rgba(${v},${v},${v},${0.25 + Math.random() * 0.35})`;
        c.lineWidth = Math.random() * 1.2;
        c.beginPath();
        const x = Math.random() * 512;
        c.moveTo(x, y);
        c.lineTo(x + 60 + Math.random() * 300, y + (Math.random() - 0.5) * 0.6);
        c.stroke();
      }
    },
    false,
  );
}

/** The I/O bracket: steel with rows of vent slots and a display connector. */
function bracketMap(): THREE.Texture {
  return canvasTexture("bracket", 128, 512, (c) => {
    const g = c.createLinearGradient(0, 0, 128, 0);
    g.addColorStop(0, "#9aa0a8");
    g.addColorStop(0.5, "#dfe3e7");
    g.addColorStop(1, "#8d939b");
    c.fillStyle = g;
    c.fillRect(0, 0, 128, 512);
    c.fillStyle = "#15181c";
    for (let y = 40; y < 300; y += 26) {
      c.beginPath();
      c.roundRect(30, y, 68, 14, 7);
      c.fill();
    }
    for (const y of [330, 410]) {
      c.beginPath();
      c.roundRect(34, y, 60, 50, 6);
      c.fill();
    }
  });
}

/** The model name, stamped on the shroud. */
function badgeMap(model: string): THREE.Texture {
  return canvasTexture(`badge:${model}`, 1024, 128, (c) => {
    c.clearRect(0, 0, 1024, 128);
    c.font = "700 72px ui-sans-serif, -apple-system, 'Segoe UI', sans-serif";
    c.textBaseline = "middle";
    c.fillStyle = "rgba(0,0,0,0.55)";
    c.fillText(model, 6, 68);
    c.fillStyle = "rgba(226,231,237,0.92)";
    c.fillText(model, 4, 64);
  });
}

// ---------------------------------------------------------------- materials

function materials() {
  const grain = brushed();
  grain.wrapS = grain.wrapT = THREE.RepeatWrapping;
  grain.repeat.set(0.6, 0.6);
  return {
    shroud: new THREE.MeshPhysicalMaterial({
      color: 0x30353d,
      metalness: 0.9,
      roughness: 0.42,
      roughnessMap: grain,
      anisotropy: 0.7,
      clearcoat: 0.25,
      clearcoatRoughness: 0.35,
      envMapIntensity: 1.1,
    }),
    trim: new THREE.MeshPhysicalMaterial({ color: 0x8b929b, metalness: 1, roughness: 0.28, roughnessMap: grain, anisotropy: 0.8 }),
    backplate: new THREE.MeshPhysicalMaterial({ color: 0x1d2025, metalness: 0.85, roughness: 0.5, roughnessMap: grain }),
    fin: new THREE.MeshStandardMaterial({ color: 0x555a61, metalness: 0.9, roughness: 0.5 }),
    well: new THREE.MeshStandardMaterial({ color: 0x07080a, metalness: 0.2, roughness: 0.9 }),
    blade: new THREE.MeshPhysicalMaterial({ color: 0x1b1e23, metalness: 0.05, roughness: 0.45, clearcoat: 0.6, clearcoatRoughness: 0.2 }),
    hub: new THREE.MeshPhysicalMaterial({ color: 0x23272d, metalness: 0.6, roughness: 0.3, clearcoat: 1 }),
    bracket: new THREE.MeshStandardMaterial({ map: bracketMap(), metalness: 1, roughness: 0.3 }),
    pcb: new THREE.MeshStandardMaterial({ color: 0x0c2a20, metalness: 0.1, roughness: 0.55 }),
    gold: new THREE.MeshStandardMaterial({ color: 0xe7b85a, metalness: 1, roughness: 0.22 }),
    heat: new THREE.MeshBasicMaterial({ color: 0xff7a1e, transparent: true, opacity: 0, blending: THREE.AdditiveBlending, depthWrite: false }),
    led: new THREE.MeshStandardMaterial({ color: 0x111111, emissive: 0xffffff, emissiveIntensity: 2, roughness: 0.4 }),
    glow: new THREE.MeshBasicMaterial({ transparent: true, blending: THREE.AdditiveBlending, depthWrite: false, opacity: 0.5 }),
    shadow: new THREE.ShadowMaterial({ opacity: 0.32 }),
  };
}

type Mats = ReturnType<typeof materials>;

function glowTexture(): THREE.Texture {
  return canvasTexture("glow", 256, 64, (c) => {
    const g = c.createRadialGradient(128, 32, 0, 128, 32, 128);
    g.addColorStop(0, "rgba(255,255,255,0.9)");
    g.addColorStop(0.35, "rgba(255,255,255,0.25)");
    g.addColorStop(1, "rgba(255,255,255,0)");
    c.fillStyle = g;
    c.fillRect(0, 0, 256, 64);
  });
}

// ---------------------------------------------------------------- finishes

/** The shroud's finish by family, as NVIDIA ships them: data-centre Hopper/Ampere cards in
 * champagne gold, A40/L40-series in black with gold trim, workstation cards in black with
 * silver, GeForce in gunmetal. */
interface Finish {
  shroud: number;
  metalness: number;
  roughness: number;
  trim: number;
  fin: number;
}

function finish(model: string): Finish {
  const m = model.toUpperCase();
  if (/\b(H100|H200|H800|A100|A800|A30|GH200|B200|B100)\b/.test(m))
    return { shroud: 0xc9a45c, metalness: 1, roughness: 0.34, trim: 0x1c1d20, fin: 0x3a3c40 };
  if (/\b(A40|L40S?|L20|A10|A16|A2|L4)\b/.test(m))
    return { shroud: 0x17191c, metalness: 0.7, roughness: 0.42, trim: 0xc9a24f, fin: 0x45484d };
  if (/RTX|QUADRO|A[456]000/.test(m) && !/GEFORCE|RTX\s*[2345]0[5-9]0/.test(m))
    return { shroud: 0x16181b, metalness: 0.75, roughness: 0.4, trim: 0xa9afb7, fin: 0x4a4e54 };
  return { shroud: 0x30353d, metalness: 0.9, roughness: 0.42, trim: 0x8b929b, fin: 0x555a61 };
}

// ---------------------------------------------------------------- the card model

// Units: about a decimetre. A two-slot card, 2.67 long, 1.11 tall, 0.38 thick.
const L = 2.67;
const H = 1.11;
const T = 0.38;

function fan(m: Mats, r: number): { group: THREE.Group; rotor: THREE.Group } {
  const group = new THREE.Group();
  // The fan's well and a bevelled rim.
  const well = new THREE.Mesh(new THREE.CylinderGeometry(r, r, 0.06, 48, 1, true), m.well);
  well.rotation.x = Math.PI / 2;
  well.position.z = -0.03;
  const back = new THREE.Mesh(new THREE.CircleGeometry(r, 48), m.well);
  back.position.z = -0.06;
  const rim = new THREE.Mesh(new THREE.TorusGeometry(r, 0.018, 12, 64), m.trim);
  group.add(well, back, rim);
  // Nine swept blades: thin curved panels pitched like a real fan's.
  const rotor = new THREE.Group();
  const shape = new THREE.Shape();
  shape.moveTo(0, 0);
  shape.quadraticCurveTo(r * 0.55, r * 0.12, r * 0.92, r * 0.05);
  shape.quadraticCurveTo(r * 0.96, r * 0.24, r * 0.86, r * 0.36);
  shape.quadraticCurveTo(r * 0.5, r * 0.34, 0, r * 0.16);
  const bladeGeo = new THREE.ExtrudeGeometry(shape, { depth: 0.006, bevelEnabled: true, bevelThickness: 0.003, bevelSize: 0.003, bevelSegments: 2 });
  for (let i = 0; i < 9; i++) {
    const b = new THREE.Mesh(bladeGeo, m.blade);
    const holder = new THREE.Group();
    b.rotation.x = 0.35;
    b.position.set(r * 0.08, 0, -0.02);
    holder.add(b);
    holder.rotation.z = (i / 9) * Math.PI * 2;
    rotor.add(holder);
  }
  const hub = new THREE.Mesh(new THREE.CylinderGeometry(r * 0.3, r * 0.32, 0.05, 40), m.hub);
  hub.rotation.x = Math.PI / 2;
  hub.position.z = -0.005;
  rotor.add(hub);
  group.add(rotor);
  return { group, rotor };
}

/** A grille of aluminium fins with a heat source behind them. */
function grille(m: Mats, w: number, h: number): { group: THREE.Group; heat: THREE.Mesh } {
  const group = new THREE.Group();
  const back = new THREE.Mesh(new THREE.PlaneGeometry(w, h), m.well);
  back.position.z = -0.09;
  const heat = new THREE.Mesh(new THREE.PlaneGeometry(w * 0.96, h * 0.9), m.heat);
  heat.position.z = -0.085;
  const pitch = 0.034;
  const n = Math.floor(w / pitch);
  const fins = new THREE.InstancedMesh(new THREE.BoxGeometry(0.005, h, 0.06), m.fin, n);
  const tmp = new THREE.Object3D();
  for (let i = 0; i < n; i++) {
    tmp.position.set(-w / 2 + pitch / 2 + i * pitch, 0, -0.035);
    tmp.updateMatrix();
    fins.setMatrixAt(i, tmp.matrix);
  }
  fins.castShadow = false;
  group.add(back, heat, fins);
  return { group, heat };
}

function roundedRect(p: THREE.Path, x: number, y: number, w: number, h: number, r: number) {
  p.moveTo(x + r, y);
  p.lineTo(x + w - r, y);
  p.quadraticCurveTo(x + w, y, x + w, y + r);
  p.lineTo(x + w, y + h - r);
  p.quadraticCurveTo(x + w, y + h, x + w - r, y + h);
  p.lineTo(x + r, y + h);
  p.quadraticCurveTo(x, y + h, x, y + h - r);
  p.lineTo(x, y + r);
  p.quadraticCurveTo(x, y, x + r, y);
}

export interface Card {
  scene: THREE.Scene;
  camera: THREE.PerspectiveCamera;
  tick: (dt: number, t: number) => void;
  update: (s: CardState) => void;
  dispose: () => void;
}

export function buildCard(initial: CardState): Card {
  const m = materials();
  const f = finish(initial.model);
  m.shroud.color.setHex(f.shroud);
  m.shroud.metalness = f.metalness;
  m.shroud.roughness = f.roughness;
  m.trim.color.setHex(f.trim);
  m.fin.color.setHex(f.fin);
  const scene = new THREE.Scene();
  scene.environment = envMap;
  const camera = new THREE.PerspectiveCamera(24, 2.15, 0.1, 50);
  camera.position.set(0.15, 0.8, 4.3);
  camera.lookAt(0.2, -0.16, 0);

  // A key light from the upper left for crisp highlights and the shadow; the room does the rest.
  const key = new THREE.DirectionalLight(0xffffff, 1.6);
  key.position.set(-3, 5, 4);
  key.castShadow = true;
  key.shadow.mapSize.set(1024, 1024);
  key.shadow.radius = 6;
  key.shadow.camera.left = -3;
  key.shadow.camera.right = 3;
  key.shadow.camera.top = 3;
  key.shadow.camera.bottom = -3;
  scene.add(key);
  const rim = new THREE.DirectionalLight(0xbfd4ff, 0.8);
  rim.position.set(4, 1.5, -3);
  scene.add(rim);

  const floor = new THREE.Mesh(new THREE.PlaneGeometry(12, 12), m.shadow);
  floor.rotation.x = -Math.PI / 2;
  floor.position.y = -H / 2 - 0.2;
  floor.receiveShadow = true;
  scene.add(floor);

  const card = new THREE.Group();
  scene.add(card);

  const kind = initial.kind;
  // Where the cooler shows through the shroud: fan openings and the fin grille.
  const fans: [number, number][] = kind === "fans" ? [[-0.55, 0.4], [0.62, 0.4]] : kind === "blower" ? [[0.86, 0.36]] : [];
  const grill: [number, number] | null = kind === "fans" ? null : kind === "blower" ? [-0.34, 1.5] : [0.08, 2.3];
  const GH = 0.74;

  // Shroud: a bevelled face plate with those openings cut out, over a body set back behind it.
  const sx = 0.06;
  const outline = new THREE.Shape();
  roundedRect(outline, -(L - 0.12) / 2, -H / 2, L - 0.12, H, 0.07);
  for (const [x, r] of fans) {
    const p = new THREE.Path();
    p.absarc(x - sx, 0.01, r + 0.012, 0, Math.PI * 2, true);
    outline.holes.push(p);
  }
  if (grill) {
    const p = new THREE.Path();
    roundedRect(p, grill[0] - sx - grill[1] / 2, 0.02 - GH / 2, grill[1], GH, 0.035);
    outline.holes.push(p);
  }
  const plateGeo = new THREE.ExtrudeGeometry(outline, {
    depth: 0.04,
    bevelEnabled: true,
    bevelThickness: 0.014,
    bevelSize: 0.014,
    bevelSegments: 4,
    curveSegments: 40,
  });
  const shroud = new THREE.Mesh(plateGeo, m.shroud);
  shroud.position.set(sx, 0, T * 0.31 - 0.04 - 0.014);
  shroud.castShadow = true;
  const body = new THREE.Mesh(new RoundedBoxGeometry(L - 0.12, H - 0.01, T * 0.62 - 0.08, 4, 0.05), m.shroud);
  body.position.set(sx, 0, -0.06);
  body.castShadow = true;
  card.add(body);
  const backplate = new THREE.Mesh(new RoundedBoxGeometry(L - 0.12, H * 0.98, 0.04, 3, 0.015), m.backplate);
  backplate.position.set(0.06, 0, -T * 0.42);
  backplate.castShadow = true;
  card.add(shroud, backplate);
  const face = T * 0.31 - 0.002;

  // Trim lines: a thin bright bevel strip along the bottom of the face.
  const trim = new THREE.Mesh(new THREE.BoxGeometry(L - 0.4, 0.018, 0.01), m.trim);
  trim.position.set(0.12, -H / 2 + 0.12, face);
  card.add(trim);

  // Light strip along the top of the face, with a soft glow over it.
  const led = new THREE.Mesh(new THREE.BoxGeometry(L - 0.5, 0.028, 0.012), m.led);
  led.position.set(0.1, H / 2 - 0.08, face + 0.004);
  const glowMat = m.glow;
  glowMat.map = glowTexture();
  const glow = new THREE.Mesh(new THREE.PlaneGeometry(L - 0.2, 0.32), glowMat);
  glow.position.set(0.1, H / 2 - 0.08, face + 0.02);
  card.add(led, glow);

  // The cooler behind the openings.
  const rotors: THREE.Group[] = [];
  let heat: THREE.Mesh | null = null;
  for (const [x, r] of fans) {
    const f = fan(m, r);
    f.group.position.set(x, 0.01, face);
    card.add(f.group);
    rotors.push(f.rotor);
  }
  if (grill) {
    const g = grille(m, grill[1], GH);
    g.group.position.set(grill[0], 0.02, face);
    card.add(g.group);
    heat = g.heat;
  }

  // The model, stamped bottom left.
  const badge = new THREE.Mesh(
    new THREE.PlaneGeometry(1.4, 0.175),
    new THREE.MeshStandardMaterial({ map: badgeMap(initial.model), transparent: true, metalness: 0.6, roughness: 0.35 }),
  );
  badge.position.set(-0.47, -H / 2 + 0.06, face + 0.002);
  badge.scale.set(0.62, 0.62, 1);
  card.add(badge);

  // The I/O bracket at the left end, the PCB edge with gold fingers below.
  const bracket = new THREE.Mesh(new THREE.BoxGeometry(0.06, H * 1.12, T * 0.9), m.bracket);
  bracket.position.set(-L / 2 + 0.03, 0.02, -0.02);
  bracket.castShadow = true;
  card.add(bracket);
  const pcb = new THREE.Mesh(new THREE.BoxGeometry(L - 0.25, 0.16, 0.02), m.pcb);
  pcb.position.set(0.05, -H / 2 - 0.05, -T * 0.25);
  card.add(pcb);
  const fingers = new THREE.InstancedMesh(new THREE.BoxGeometry(0.018, 0.085, 0.022), m.gold, 46);
  const tmp = new THREE.Object3D();
  for (let i = 0; i < 46; i++) {
    tmp.position.set(-0.75 + i * 0.026 + (i > 10 ? 0.04 : 0), -H / 2 - 0.09, -T * 0.25);
    tmp.updateMatrix();
    fingers.setMatrixAt(i, tmp.matrix);
  }
  card.add(fingers);

  // A ghost (staging): wireframe-ish, translucent.
  const ghostables: THREE.Material[] = [m.shroud, m.backplate, m.trim, m.fin, m.blade, m.hub, m.bracket, m.pcb, m.gold, m.well];

  let s = initial;
  let tilt = 0;
  let angle = 0;
  const color = new THREE.Color();

  function update(next: CardState) {
    s = next;
    color.set(next.color);
    m.led.emissive.copy(color);
    m.led.emissiveIntensity = 1.2 + next.load * 2.2;
    m.glow.color.copy(color);
    m.glow.opacity = 0.18 + next.load * 0.42;
    m.hub.emissive = color.clone().multiplyScalar(0.25);
    m.heat.opacity = Math.min(1, next.load * 1.1);
    // Hot fins: the heatsink glows from within as the load rises.
    m.fin.emissive.setHSL(0.045 + next.load * 0.015, 1, 0.32);
    m.fin.emissiveIntensity = next.ghost ? 0 : next.load * next.load * 0.75;
    m.heat.color.setHSL(0.07 - next.load * 0.03, 1, 0.42 + next.load * 0.16);
    for (const mat of ghostables) {
      mat.transparent = next.ghost;
      mat.opacity = next.ghost ? 0.22 : 1;
      mat.needsUpdate = true;
    }
    m.shadow.opacity = next.ghost ? 0.08 : 0.32;
  }
  update(initial);

  function tick(dt: number, t: number) {
    // Fans: up to ~5 turns a second flat out; stopped when idle.
    const speed = s.idle || s.ghost ? 0 : 0.6 + s.spin * 30;
    angle -= speed * dt;
    for (const r of rotors) r.rotation.z = angle;
    // Heat shimmer: the glow breathes slightly with load.
    if (heat) heat.scale.y = 1 + Math.sin(t * 3.1) * 0.015 * s.load;
    // A slow sway; pointing at the card squares it up.
    const target = s.hover ? 1 : 0;
    tilt += (target - tilt) * Math.min(1, dt * 6);
    const sway = Math.sin(t * 0.55 + s.phase) * 0.09 * (1 - tilt);
    card.rotation.y = -0.42 * (1 - tilt) + sway - 0.08 * tilt;
    card.rotation.x = 0.12 * (1 - tilt) + Math.sin(t * 0.4 + s.phase) * 0.02 * (1 - tilt);
    card.position.y = 0.05 * tilt;
  }

  function dispose() {
    scene.traverse((o) => {
      const mesh = o as THREE.Mesh;
      if (mesh.geometry) mesh.geometry.dispose();
    });
    for (const mat of Object.values(m)) mat.dispose();
  }

  return { scene, camera, tick, update, dispose };
}

// ---------------------------------------------------------------- the frame loop

interface Slot {
  canvas: HTMLCanvasElement;
  card: Card;
  visible: boolean;
}

const slots = new Set<Slot>();
let raf = 0;
let last = 0;
const FRAME = 1000 / 40;
const motion = typeof matchMedia === "function" ? matchMedia("(prefers-reduced-motion: reduce)") : null;
const observer =
  typeof IntersectionObserver === "function"
    ? new IntersectionObserver((entries) => {
        for (const e of entries) for (const s of slots) if (s.canvas === e.target) s.visible = e.isIntersecting;
      })
    : null;

function frame(now: number) {
  raf = requestAnimationFrame(frame);
  if (now - last < FRAME || document.hidden) return;
  const dt = Math.min(0.1, (now - (last || now)) / 1000);
  last = now;
  const r = shared();
  if (!r) return;
  const still = motion?.matches ?? false;
  // One drawing buffer as big as the biggest card; each card renders into its corner.
  let bw = 1;
  let bh = 1;
  const dpr = Math.min(2, window.devicePixelRatio || 1);
  for (const s of slots) {
    if (!s.visible) continue;
    const w = Math.max(1, Math.round(s.canvas.clientWidth * dpr));
    const h = Math.max(1, Math.round(s.canvas.clientHeight * dpr));
    if (s.canvas.width !== w || s.canvas.height !== h) {
      s.canvas.width = w;
      s.canvas.height = h;
    }
    bw = Math.max(bw, w);
    bh = Math.max(bh, h);
  }
  const size = r.getDrawingBufferSize(new THREE.Vector2());
  if (size.x < bw || size.y < bh) r.setSize(Math.max(bw, size.x), Math.max(bh, size.y), false);
  const buf = r.getDrawingBufferSize(new THREE.Vector2());
  for (const s of slots) {
    if (!s.visible) continue;
    const { width: w, height: h } = s.canvas;
    s.card.tick(still ? 0 : dt, still ? 0 : now / 1000);
    s.card.camera.aspect = w / h;
    s.card.camera.updateProjectionMatrix();
    r.setScissorTest(true);
    r.setViewport(0, buf.y - h, w, h);
    r.setScissor(0, buf.y - h, w, h);
    r.clear();
    r.render(s.card.scene, s.card.camera);
    const ctx = s.canvas.getContext("2d");
    if (ctx) {
      ctx.clearRect(0, 0, w, h);
      ctx.drawImage(r.domElement, 0, 0, w, h, 0, 0, w, h);
    }
  }
}

/** Starts drawing a card on `canvas`; returns its handle (update, stop). */
export function mount(canvas: HTMLCanvasElement, state: CardState): { update: (s: CardState) => void; stop: () => void } | null {
  if (!shared()) return null;
  const slot: Slot = { canvas, card: buildCard(state), visible: true };
  slots.add(slot);
  observer?.observe(canvas);
  if (!raf) raf = requestAnimationFrame(frame);
  return {
    update: (s) => slot.card.update(s),
    stop: () => {
      observer?.unobserve(canvas);
      slots.delete(slot);
      slot.card.dispose();
      if (!slots.size && raf) {
        cancelAnimationFrame(raf);
        raf = 0;
      }
    },
  };
}
