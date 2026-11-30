// Photoreal GPU cards for the Fleet view, rendered with three.js: physically based metals lit by a
// studio environment, real fin and fan geometry, heat glowing between the fins, a soft contact
// shadow. One shared renderer draws every card in turn and copies it onto the card's own 2D
// canvas, so a page of cards uses a single WebGL context. Loaded only with the Fleet view.

import * as THREE from "three";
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
    r.toneMappingExposure = 1.0;
    r.outputColorSpace = THREE.SRGBColorSpace;
    r.shadowMap.enabled = true;
    r.shadowMap.type = THREE.PCFShadowMap;
    r.setClearColor(0x000000, 0);
    const pmrem = new THREE.PMREMGenerator(r);
    envMap = pmrem.fromScene(studio(), 0.02).texture;
    pmrem.dispose();
    renderer = r;
  } catch {
    renderer = null;
  }
  return renderer;
}

/** A product-photography studio for reflections: a dark sweep, a big softbox overhead, strip
 * lights at both sides and a dim fill from the front. Metal mostly shows what it reflects, so
 * this is what makes the shrouds read as anodised aluminium rather than plastic. */
function studio(): THREE.Scene {
  const scene = new THREE.Scene();
  const room = new THREE.Mesh(new THREE.BoxGeometry(30, 16, 30), new THREE.MeshBasicMaterial({ color: 0x2a2d32, side: THREE.BackSide }));
  scene.add(room);
  const light = (w: number, h: number, intensity: number, pos: [number, number, number], look: [number, number, number], tint = 0xffffff) => {
    const m = new THREE.Mesh(new THREE.PlaneGeometry(w, h), new THREE.MeshBasicMaterial({ color: new THREE.Color(tint).multiplyScalar(intensity), side: THREE.DoubleSide }));
    m.position.set(...pos);
    m.lookAt(...look);
    scene.add(m);
  };
  light(14, 6, 6, [0, 7.5, 1], [0, 0, 0]); // key softbox overhead
  light(2.2, 10, 9, [-11, 2, 3], [0, 0, 0]); // left strip
  light(2.2, 10, 7, [11, 1.5, -2], [0, 0, 0], 0xdfe8ff); // right strip, a little cool
  light(22, 12, 2.2, [2, 2, 14], [0, 0, 0]); // the white card behind the camera: front fill
  light(6, 3, 5, [5, 5, 9], [0, 0, 0]); // a small high softbox for a specular kick
  light(30, 3, 0.35, [0, -7.9, 0], [0, 10, 0]); // floor bounce
  return scene;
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

/** Brushed-metal surface: a normal map of fine horizontal grooves. */
function brushedNormal(): THREE.Texture {
  return canvasTexture(
    "brushed-normal",
    512,
    512,
    (c) => {
      const img = c.createImageData(512, 512);
      // Height: per-row noise, smeared along x; normal from its vertical slope.
      const rowH = new Float32Array(512);
      for (let y = 0; y < 512; y++) rowH[y] = Math.random();
      for (let y = 0; y < 512; y++) {
        const dy = (rowH[(y + 1) % 512]! - rowH[(y + 511) % 512]!) * 0.5;
        for (let x = 0; x < 512; x++) {
          const jitter = (Math.random() - 0.5) * 0.08;
          const i = (y * 512 + x) * 4;
          img.data[i] = 128 + jitter * 127;
          img.data[i + 1] = 128 + (dy * 0.35 + jitter) * 127;
          img.data[i + 2] = 255;
          img.data[i + 3] = 255;
        }
      }
      c.putImageData(img, 0, 0);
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

// ---------------------------------------------------------------- designs

/** What a GPU physically looks like, from reference photos and spec sheets (dimensions in
 * millimetres; the scene's unit is 100 mm). */
interface Design {
  form: "pcie" | "module";
  /** Length (bracket to tail), height, thickness. Modules: board width, depth, heatsink height. */
  len: number;
  hgt: number;
  thick: number;
  /** The big face: flat champagne gold (Ampere/Hopper data centre), glossy black (L40-series,
   * workstation, Blackwell), silver frame (GeForce 40), gunmetal (GeForce 30), or the T4's. */
  face: "gold" | "black" | "silver" | "gunmetal" | "t4";
  /** Gold vertical ribbing along the top and bottom edges, next to a black band. */
  ribs: boolean;
  cooler: "passive" | "blower" | "fans" | "flow";
  nvlink: number;
  /** A connector cover on the edge band (sync/stereo, or the L40S's blank). */
  covers: number;
  power: "tail" | "top" | "none";
  ports: number;
  /** Module heatsink fin colour. */
  sink?: number;
  label: string;
}

const GOLD = 0xc2a978;

/** The design for a model name as providers report it ("H100 SXM", "H100 (80 GB PCIe)",
 * "RTX 6000 Ada", "A40", "RTX PRO 6000 Server Edition", "RTX 4090", ...). */
export function designFor(model: string): Design {
  const m = model.toUpperCase();
  const has = (re: RegExp) => re.test(m);
  const label = model.replace(/\s*\(.*\)\s*/, " ").trim();
  // Server modules: a board under a tall heatsink.
  if (has(/SXM|HGX|\bB[23]00\b|GH200|MI3\d\dX|OAM/)) {
    const gold = has(/H100|H200|H800/);
    const tall = has(/B[23]00/);
    return {
      form: "module",
      len: has(/MI3/) ? 165 : 150,
      hgt: has(/MI3/) ? 102 : 105,
      thick: tall ? 120 : has(/V100/) ? 60 : 85,
      face: gold ? "gold" : "silver",
      ribs: false,
      cooler: "passive",
      nvlink: 0,
      covers: 0,
      power: "none",
      ports: 0,
      sink: gold ? GOLD : has(/B[23]00/) ? 0x6f747b : 0xb9bfc6,
      label,
    };
  }
  const pcie = (d: Partial<Design>): Design => ({
    form: "pcie",
    len: 267,
    hgt: 111,
    thick: 40,
    face: "black",
    ribs: true,
    cooler: "blower",
    nvlink: 0,
    covers: 0,
    power: "tail",
    ports: 4,
    label,
    ...d,
  });
  if (has(/\bT4\b/)) return pcie({ len: 168, hgt: 69, thick: 20, face: "t4", ribs: false, cooler: "passive", power: "none", ports: 0 });
  if (has(/\bL4\b|\bA2\b/)) return pcie({ len: 168, hgt: 69, thick: 20, face: "gold", ribs: false, cooler: "passive", power: "none", ports: 0 });
  if (has(/\bA10G?\b/)) return pcie({ thick: 20, face: "gold", cooler: "passive", ports: 0 });
  if (has(/H100|H200|H800|A100|A800|\bA30\b|V100/))
    return pcie({ face: "gold", cooler: "passive", nvlink: has(/A30/) ? 1 : has(/V100/) ? 0 : 3, ports: 0 });
  if (has(/\bA40\b/)) return pcie({ face: "gold", cooler: "passive", nvlink: 1, ports: 3 });
  if (has(/\bL40S?\b|\bL20\b/)) return pcie({ face: "black", cooler: "passive", covers: 1, ports: 4 });
  if (has(/PRO\s*\d+.*(SERVER|\bSE\b)/)) return pcie({ face: "black", cooler: "passive", covers: 1, ports: 4 });
  // GeForce and the RTX PRO 6000 Workstation: open fans.
  if (has(/PRO\s*6000/) && !has(/MAX-?Q/)) return pcie({ len: 304, hgt: 137, face: "black", ribs: false, cooler: "fans", power: "top" });
  if (has(/RTX\s*50[789]0/)) return pcie({ len: 304, hgt: 137, face: "black", ribs: false, cooler: "fans", power: "top" });
  if (has(/RTX\s*40[6-9]0/)) return pcie({ len: 304, hgt: 137, thick: 61, face: "silver", ribs: false, cooler: "flow", power: "top" });
  if (has(/RTX\s*30[6-9]0/)) return pcie({ len: has(/3090/) ? 313 : 285, hgt: has(/3090/) ? 138 : 112, thick: has(/3090/) ? 54 : 40, face: "gunmetal", ribs: false, cooler: "flow", power: "top" });
  // Workstation blowers: black, gold-ribbed edges, the fan at the tail.
  if (has(/2000|4000\s*SFF|A2000/)) return pcie({ len: 168, hgt: 69, thick: 40 });
  if (has(/PRO\s*4000|RTX\s*4000|A4000/)) return pcie({ len: 241, thick: 20 });
  return pcie({ nvlink: has(/A6000|A5000|A4500/) ? 1 : 0, covers: has(/6000|5000/) && !has(/PRO/) ? 1 : 0 });
}

// ---------------------------------------------------------------- materials

/** Sand-blasted anodised metal: fine isotropic noise, for normals. */
function blastedNormal(): THREE.Texture {
  return canvasTexture(
    "blasted",
    256,
    256,
    (c) => {
      const img = c.createImageData(256, 256);
      for (let i = 0; i < img.data.length; i += 4) {
        img.data[i] = 128 + (Math.random() - 0.5) * 22;
        img.data[i + 1] = 128 + (Math.random() - 0.5) * 22;
        img.data[i + 2] = 255;
        img.data[i + 3] = 255;
      }
      c.putImageData(img, 0, 0);
    },
    false,
  );
}

function materials(d: Design) {
  const grain = brushed();
  grain.wrapS = grain.wrapT = THREE.RepeatWrapping;
  grain.repeat.set(0.6, 0.6);
  const grooves = brushedNormal();
  grooves.wrapS = grooves.wrapT = THREE.RepeatWrapping;
  grooves.repeat.set(0.8, 0.8);
  const blast = blastedNormal();
  blast.wrapS = blast.wrapT = THREE.RepeatWrapping;
  blast.repeat.set(3, 3);
  const face = {
    gold: () => new THREE.MeshPhysicalMaterial({ color: GOLD, metalness: 1, roughness: 0.5, normalMap: blast, normalScale: new THREE.Vector2(0.25, 0.25) }),
    black: () => new THREE.MeshPhysicalMaterial({ color: 0x0c0d0f, metalness: 0.2, roughness: 0.3, clearcoat: 0.9, clearcoatRoughness: 0.12 }),
    silver: () =>
      new THREE.MeshPhysicalMaterial({ color: 0xa9adb2, metalness: 1, roughness: 0.38, roughnessMap: grain, normalMap: grooves, normalScale: new THREE.Vector2(0.3, 0.3), anisotropy: 0.7 }),
    gunmetal: () => new THREE.MeshPhysicalMaterial({ color: 0x3c4046, metalness: 1, roughness: 0.4, roughnessMap: grain, normalMap: grooves, anisotropy: 0.6 }),
    t4: () => new THREE.MeshPhysicalMaterial({ color: 0x8e949b, metalness: 1, roughness: 0.42, roughnessMap: grain, anisotropy: 0.6 }),
  }[d.face]();
  return {
    face,
    band: new THREE.MeshPhysicalMaterial({ color: 0x0e0f11, metalness: 0.3, roughness: 0.45, clearcoat: 0.4 }),
    rib: new THREE.MeshPhysicalMaterial({ color: GOLD, metalness: 1, roughness: 0.42, normalMap: blast, normalScale: new THREE.Vector2(0.2, 0.2) }),
    cover: new THREE.MeshStandardMaterial({ color: 0x050607, metalness: 0.1, roughness: 0.75 }),
    fin: new THREE.MeshStandardMaterial({ color: d.sink ?? 0x9aa0a7, metalness: 1, roughness: 0.38 }),
    well: new THREE.MeshStandardMaterial({ color: 0x060708, metalness: 0.2, roughness: 0.9 }),
    blade: new THREE.MeshPhysicalMaterial({ color: d.face === "silver" ? 0x16181b : 0x1b1e23, metalness: 0.05, roughness: 0.45, clearcoat: 0.6, clearcoatRoughness: 0.2 }),
    hub: new THREE.MeshPhysicalMaterial({ color: 0x23272d, metalness: 0.6, roughness: 0.3, clearcoat: 1 }),
    bracket: new THREE.MeshStandardMaterial({ color: 0x8c8176, metalness: 1, roughness: 0.42 }),
    port: new THREE.MeshStandardMaterial({ color: 0x0a0a0b, metalness: 0.4, roughness: 0.5 }),
    pcb: new THREE.MeshStandardMaterial({ color: 0x10241c, metalness: 0.15, roughness: 0.55 }),
    gold: new THREE.MeshStandardMaterial({ color: 0xe2b45a, metalness: 1, roughness: 0.22 }),
    plastic: new THREE.MeshStandardMaterial({ color: 0x111214, metalness: 0, roughness: 0.6 }),
    green: new THREE.MeshStandardMaterial({ color: 0x76b900, emissive: 0x2a4a00, metalness: 0.2, roughness: 0.4 }),
    shadow: new THREE.ShadowMaterial({ opacity: 0.3 }),
  };
}

type Mats = ReturnType<typeof materials>;

// ---------------------------------------------------------------- parts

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

/** A row of thin boxes, as one instanced mesh. */
function row(geo: THREE.BufferGeometry, mat: THREE.Material, n: number, at: (i: number, o: THREE.Object3D) => void): THREE.InstancedMesh {
  const mesh = new THREE.InstancedMesh(geo, mat, n);
  const o = new THREE.Object3D();
  for (let i = 0; i < n; i++) {
    o.position.set(0, 0, 0);
    o.rotation.set(0, 0, 0);
    at(i, o);
    o.updateMatrix();
    mesh.setMatrixAt(i, o.matrix);
  }
  return mesh;
}

/** An axial fan (open-air cards): nine swept blades in a well. */
function axialFan(m: Mats, r: number): { group: THREE.Group; rotor: THREE.Group } {
  const group = new THREE.Group();
  const well = new THREE.Mesh(new THREE.CylinderGeometry(r, r, 0.08, 48, 1, true), m.well);
  well.rotation.x = Math.PI / 2;
  well.position.z = -0.04;
  const back = new THREE.Mesh(new THREE.CircleGeometry(r, 48), m.well);
  back.position.z = -0.08;
  group.add(well, back);
  const rotor = new THREE.Group();
  const shape = new THREE.Shape();
  shape.moveTo(0, 0);
  shape.quadraticCurveTo(r * 0.55, r * 0.12, r * 0.93, r * 0.05);
  shape.quadraticCurveTo(r * 0.97, r * 0.26, r * 0.86, r * 0.38);
  shape.quadraticCurveTo(r * 0.5, r * 0.34, 0, r * 0.16);
  const blade = new THREE.ExtrudeGeometry(shape, { depth: 0.006, bevelEnabled: true, bevelThickness: 0.003, bevelSize: 0.003, bevelSegments: 2 });
  for (let i = 0; i < 9; i++) {
    const b = new THREE.Mesh(blade, m.blade);
    const holder = new THREE.Group();
    b.rotation.x = 0.35;
    b.position.set(r * 0.08, 0, -0.03);
    holder.add(b);
    holder.rotation.z = (i / 9) * Math.PI * 2;
    rotor.add(holder);
  }
  const hub = new THREE.Mesh(new THREE.CylinderGeometry(r * 0.3, r * 0.32, 0.05, 40), m.hub);
  hub.rotation.x = Math.PI / 2;
  hub.position.z = -0.01;
  rotor.add(hub);
  group.add(rotor);
  return { group, rotor };
}

/** A blower impeller seen through its intake: many short curved vanes around a hub. */
function blowerFan(m: Mats, r: number): { group: THREE.Group; rotor: THREE.Group } {
  const group = new THREE.Group();
  const back = new THREE.Mesh(new THREE.CircleGeometry(r, 48), m.well);
  back.position.z = -0.07;
  group.add(back);
  const rotor = new THREE.Group();
  const vane = new THREE.BoxGeometry(r * 0.34, 0.012, 0.06);
  rotor.add(
    row(vane, m.blade, 28, (i, o) => {
      const a = (i / 28) * Math.PI * 2;
      o.position.set(Math.cos(a) * r * 0.7, Math.sin(a) * r * 0.7, -0.035);
      o.rotation.z = a + 0.5;
    }),
  );
  const hub = new THREE.Mesh(new THREE.CylinderGeometry(r * 0.48, r * 0.5, 0.04, 40), m.hub);
  hub.rotation.x = Math.PI / 2;
  hub.position.z = -0.02;
  rotor.add(hub);
  group.add(rotor);
  return { group, rotor };
}

// ---------------------------------------------------------------- the card model

export interface Card {
  scene: THREE.Scene;
  camera: THREE.PerspectiveCamera;
  tick: (dt: number, t: number) => void;
  update: (s: CardState) => void;
  dispose: () => void;
}

/** A PCIe card in the x-y plane: face towards +z, bracket at -x, top edge at +y. */
function pcieCard(d: Design, m: Mats, rotors: THREE.Group[], hot: THREE.Material[]): THREE.Group {
  const g = new THREE.Group();
  const L = d.len / 100;
  const H = d.hgt / 100;
  const T = d.thick / 100;
  const r = Math.min(0.03, T * 0.12);

  // The body. Ribbed cards: a gold face over a black core, so the edges can show the band and
  // the ribs; others: one slab in the face finish.
  const body = new THREE.Mesh(new RoundedBoxGeometry(L, H, T, 4, r), d.ribs ? m.band : m.face);
  body.castShadow = true;
  g.add(body);

  // Openings in the face: fans, or the blower's intake at the tail.
  const holes: [number, number, number][] = [];
  if (d.cooler === "fans") holes.push([-L * 0.3, 0, H * 0.4], [L * 0.3, 0, H * 0.4]);
  if (d.cooler === "flow") holes.push([-L * 0.24, 0, H * 0.4]);
  if (d.cooler === "blower") holes.push([L / 2 - H * 0.42, H * 0.02, H * 0.3]);
  const plate = new THREE.Shape();
  roundedRect(plate, -L / 2 + 0.004, -H / 2 + 0.004, L - 0.008, H - 0.008, r);
  for (const [x, y, rad] of holes) {
    const p = new THREE.Path();
    p.absarc(x, y, rad, 0, Math.PI * 2, true);
    plate.holes.push(p);
  }
  if (d.cooler === "flow") {
    // GeForce 40/30 flow-through: an open fin window at the tail.
    const p = new THREE.Path();
    roundedRect(p, L * 0.08, -H * 0.36, L * 0.34, H * 0.72, 0.03);
    plate.holes.push(p);
  }
  const faceMesh = new THREE.Mesh(
    new THREE.ExtrudeGeometry(plate, { depth: 0.012, bevelEnabled: true, bevelThickness: 0.006, bevelSize: 0.006, bevelSegments: 3, curveSegments: 48 }),
    m.face,
  );
  faceMesh.position.z = T / 2 - 0.006;
  faceMesh.castShadow = true;
  g.add(faceMesh);
  const fz = T / 2 + 0.012;
  for (const [x, y, rad] of holes) {
    const f = d.cooler === "blower" ? blowerFan(m, rad) : axialFan(m, rad);
    f.group.position.set(x, y, fz - 0.012);
    g.add(f.group);
    rotors.push(f.rotor);
  }
  if (d.cooler === "flow") {
    const fins = row(new THREE.BoxGeometry(0.004, H * 0.72, 0.1), m.fin, Math.floor((L * 0.34) / 0.026), (i, o) => o.position.set(L * 0.08 + 0.013 + i * 0.026, 0, T / 2 - 0.05));
    g.add(fins);
    hot.push(m.fin);
  }
  if (d.face === "t4") {
    // T4: two green bars and grooves across the middle of the face.
    for (const y of [H * 0.27, -H * 0.27]) {
      const bar = new THREE.Mesh(new THREE.BoxGeometry(L * 0.62, H * 0.07, 0.008), m.green);
      bar.position.set(L * 0.05, y, fz);
      g.add(bar);
    }
    g.add(row(new THREE.BoxGeometry(L * 0.6, 0.006, 0.004), m.band, 10, (i, o) => o.position.set(L * 0.05, -H * 0.2 + i * H * 0.045, fz)));
  }

  // Edges: a black band beside the face, then gold vertical ribs to the back (top and bottom).
  if (d.ribs) {
    const band = T * 0.36;
    const ribW = 0.012;
    const pitch = 0.03;
    const ribs = Math.floor((L - 0.08) / pitch);
    const ribGeo = new THREE.BoxGeometry(ribW, 0.012, T - band - 0.01);
    for (const side of [1, -1]) {
      const strip = new THREE.Mesh(new THREE.BoxGeometry(L - 0.04, 0.004, T - band), m.rib);
      strip.position.set(0, side * (H / 2 + 0.001), -band / 2);
      g.add(strip);
      g.add(
        row(ribGeo, m.rib, ribs, (i, o) => o.position.set(-L / 2 + 0.04 + pitch / 2 + i * pitch, side * (H / 2 + 0.006), -band / 2)),
      );
    }
    hot.push(m.rib);
    // Connector covers on the top band: NVLink fingers or sync/stereo.
    const n = d.nvlink + d.covers;
    for (let i = 0; i < n; i++) {
      const w = d.nvlink ? Math.min(0.62, (L * 0.62) / n - 0.06) : 0.42;
      const cover = new THREE.Mesh(new THREE.BoxGeometry(w, 0.01, band * 0.62), m.cover);
      cover.position.set(-L / 2 + 0.34 + w / 2 + i * (w + 0.07), H / 2 + 0.004, T / 2 - band / 2);
      g.add(cover);
    }
    // The model name on the band, at the bracket end.
    const label = new THREE.Mesh(new THREE.PlaneGeometry(0.6, 0.075), new THREE.MeshBasicMaterial({ map: badgeMap(d.label), transparent: true, opacity: 0.75 }));
    label.rotation.x = -Math.PI / 2;
    label.position.set(-L / 2 + 0.38, H / 2 + 0.0105, T / 2 - band / 2);
    label.scale.set(0.5, 0.5, 1);
    g.add(label);
  }

  // The tail end: open fins for straight-through airflow (passive and blower cards).
  if (d.cooler === "passive" || d.cooler === "blower") {
    const end = new THREE.Mesh(new THREE.PlaneGeometry(T * 0.86, H * 0.86), m.well);
    end.rotation.y = Math.PI / 2;
    end.position.set(L / 2 + 0.001, 0, 0);
    g.add(end);
    const n = Math.floor((H * 0.84) / 0.022);
    g.add(row(new THREE.BoxGeometry(0.02, 0.004, T * 0.84), m.fin, n, (i, o) => o.position.set(L / 2 - 0.006, -H * 0.42 + 0.011 + i * 0.022, 0)));
    hot.push(m.fin);
    if (d.power === "tail") {
      const plug = new THREE.Mesh(new THREE.BoxGeometry(0.03, 0.08, 0.2), m.plastic);
      plug.position.set(L / 2 + 0.012, H * 0.3, -T * 0.1);
      g.add(plug);
    }
  }
  if (d.power === "top") {
    const plug = new THREE.Mesh(new THREE.BoxGeometry(0.2, 0.04, 0.1), m.plastic);
    plug.position.set(L * 0.12, H / 2 + 0.02, 0);
    g.add(plug);
  }

  // Bracket: a steel plate past the bracket end, taller than the card, with its top tab.
  const bh = H + 0.14;
  const bracket = new THREE.Mesh(new THREE.BoxGeometry(0.012, bh, Math.max(T, 0.2) + 0.02), m.bracket);
  bracket.position.set(-L / 2 - 0.012, -0.04, 0);
  bracket.castShadow = true;
  const tab = new THREE.Mesh(new THREE.BoxGeometry(0.11, 0.012, Math.max(T, 0.2) + 0.02), m.bracket);
  tab.position.set(-L / 2 - 0.07, H / 2 + 0.024, 0);
  g.add(bracket, tab);
  // Its outside: display ports, else vent holes.
  for (let i = 0; i < d.ports; i++) {
    const p = new THREE.Mesh(new THREE.BoxGeometry(0.004, 0.11, 0.06), m.port);
    p.position.set(-L / 2 - 0.02, H / 2 - 0.12 - i * 0.15, T / 2 - 0.06);
    g.add(p);
  }

  // The PCB edge and the gold fingers below the card.
  const pcbLen = Math.min(L * 0.6, 1.4);
  const pcb = new THREE.Mesh(new THREE.BoxGeometry(pcbLen, 0.08, 0.016), m.pcb);
  pcb.position.set(-L / 2 + 0.12 + pcbLen / 2, -H / 2 - 0.02, -T * 0.3);
  g.add(pcb);
  g.add(
    row(new THREE.BoxGeometry(0.008, 0.075, 0.018), m.gold, 82, (i, o) =>
      o.position.set(-L / 2 + 0.135 + i * 0.01 + (i > 10 ? 0.02 : 0), -H / 2 - 0.045, -T * 0.3),
    ),
  );
  return g;
}

/** A server module (SXM, OAM): a board lying flat under a tall finned heatsink. */
function moduleCard(d: Design, m: Mats, hot: THREE.Material[]): THREE.Group {
  const g = new THREE.Group();
  const W = d.len / 100;
  const D = d.hgt / 100;
  const S = d.thick / 100;
  const board = new THREE.Mesh(new RoundedBoxGeometry(W + 0.12, 0.03, D + 0.1, 2, 0.01), m.pcb);
  board.position.y = -S / 2 - 0.015;
  board.castShadow = true;
  g.add(board);
  // Components around the heatsink's foot: VRM chokes along the front edge.
  g.add(
    row(new THREE.BoxGeometry(0.05, 0.035, 0.05), m.plastic, 14, (i, o) => o.position.set(-W / 2 + 0.06 + i * ((W - 0.12) / 13), -S / 2 + 0.017, D / 2 + 0.02)),
  );
  // The heatsink: a base, then fins along the airflow (front to back), with a top plate.
  const base = new THREE.Mesh(new THREE.BoxGeometry(W, 0.06, D), m.fin);
  base.position.y = -S / 2 + 0.03;
  base.castShadow = true;
  g.add(base);
  // A dark core so the gaps between the fins read as gaps.
  const core = new THREE.Mesh(new THREE.BoxGeometry(W - 0.03, S - 0.09, D - 0.03), m.well);
  core.position.y = 0.01;
  g.add(core);
  const pitch = 0.03;
  const n = Math.floor(W / pitch);
  g.add(row(new THREE.BoxGeometry(0.005, S - 0.08, D), m.fin, n, (i, o) => o.position.set(-W / 2 + pitch / 2 + i * pitch, 0.01, 0)));
  // End plates closing the fin stack on both sides.
  for (const x of [-W / 2, W / 2]) {
    const plate = new THREE.Mesh(new THREE.BoxGeometry(0.012, S - 0.08, D), m.fin);
    plate.position.set(x, 0.01, 0);
    g.add(plate);
  }
  const top = new THREE.Mesh(new RoundedBoxGeometry(W, 0.025, D, 2, 0.008), m.face);
  top.position.y = S / 2 - 0.0125;
  top.castShadow = true;
  g.add(top);
  const label = new THREE.Mesh(new THREE.PlaneGeometry(0.8, 0.1), new THREE.MeshBasicMaterial({ map: badgeMap(d.label), transparent: true, opacity: 0.7 }));
  label.rotation.x = -Math.PI / 2;
  label.position.set(-W / 2 + 0.5, S / 2 + 0.001, D / 2 - 0.12);
  label.scale.set(0.6, 0.6, 1);
  g.add(label);
  hot.push(m.fin);
  return g;
}

export function buildCard(initial: CardState): Card {
  const d = designFor(initial.model);
  const m = materials(d);
  const scene = new THREE.Scene();
  scene.environment = envMap;
  const camera = new THREE.PerspectiveCamera(24, 2.15, 0.1, 50);

  // A key light from the upper left for crisp highlights and the shadow; the studio does the rest.
  const key = new THREE.DirectionalLight(0xffffff, 1.5);
  key.position.set(-3, 5, 4);
  key.castShadow = true;
  key.shadow.mapSize.set(1024, 1024);
  key.shadow.radius = 6;
  key.shadow.camera.left = -3;
  key.shadow.camera.right = 3;
  key.shadow.camera.top = 3;
  key.shadow.camera.bottom = -3;
  scene.add(key);
  const rim = new THREE.DirectionalLight(0xdfe8ff, 0.7);
  rim.position.set(4, 1.5, -3);
  scene.add(rim);

  const rotors: THREE.Group[] = [];
  const hot: THREE.Material[] = [];
  const card = new THREE.Group();
  const model = d.form === "module" ? moduleCard(d, m, hot) : pcieCard(d, m, rotors, hot);
  card.add(model);
  scene.add(card);

  // Frame it: the floor just under it, the camera far enough back that it fills the view.
  const box = new THREE.Box3().setFromObject(model);
  const size = box.getSize(new THREE.Vector3());
  const floor = new THREE.Mesh(new THREE.PlaneGeometry(14, 14), m.shadow);
  floor.rotation.x = -Math.PI / 2;
  floor.position.y = box.min.y - 0.06;
  floor.receiveShadow = true;
  scene.add(floor);
  // Fit its width and its height (with what shows of its depth) in the frame.
  const vfov = THREE.MathUtils.degToRad(24);
  const hfov = 2 * Math.atan(Math.tan(vfov / 2) * 2.15);
  const fitW = (size.x * 0.5 + size.z * 0.25) / Math.tan(hfov / 2);
  const fitH = (size.y * 0.5 + size.z * 0.45) / Math.tan(vfov / 2);
  const dist = d.form === "module" ? Math.max(fitW, fitH) * 1.08 + size.z * 0.25 : Math.max(fitW, fitH) * 1.1 + 0.3;
  // From above and in front, as in a product shot: the face, the top edge and the tail.
  const elev = THREE.MathUtils.degToRad(d.form === "module" ? 32 : 34);
  camera.position.set(dist * 0.08, Math.sin(elev) * dist, Math.cos(elev) * dist);
  camera.lookAt(0.04, (box.min.y + box.max.y) / 2 - 0.04, 0);

  const ghostables = Object.values(m).filter((x) => x !== m.shadow);
  let s = initial;
  let tilt = 0;
  let angle = 0;
  const heat = new THREE.Color();

  function update(next: CardState) {
    s = next;
    // Hot metal: the fins (and ribs) glow from within as the load rises.
    heat.setHSL(0.045 + next.load * 0.015, 1, 0.32);
    for (const mat of hot) {
      const std = mat as THREE.MeshStandardMaterial;
      std.emissive.copy(heat);
      const k = mat === m.rib ? 0.22 : d.form === "module" ? 0.18 : 0.75;
      std.emissiveIntensity = next.ghost ? 0 : next.load * next.load * k;
    }
    for (const mat of ghostables) {
      mat.transparent = next.ghost;
      mat.opacity = next.ghost ? 0.22 : 1;
      mat.needsUpdate = true;
    }
    m.shadow.opacity = next.ghost ? 0.08 : 0.3;
  }
  update(initial);

  function tick(dt: number, t: number) {
    const speed = s.idle || s.ghost ? 0 : 0.6 + s.spin * 30;
    angle -= speed * dt;
    for (const r of rotors) r.rotation.z = angle;
    const target = s.hover ? 1 : 0;
    tilt += (target - tilt) * Math.min(1, dt * 6);
    const sway = Math.sin(t * 0.55 + s.phase) * 0.08 * (1 - tilt);
    if (d.form === "module") {
      card.rotation.y = -0.5 + sway + 0.25 * tilt;
    } else {
      card.rotation.y = -0.36 * (1 - tilt) + sway - 0.08 * tilt;
      card.rotation.x = Math.sin(t * 0.4 + s.phase) * 0.02 * (1 - tilt);
    }
    card.position.y = 0.04 * tilt;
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
