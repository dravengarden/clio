// Draws the Milky Way behind the constellation Vela. Each <canvas data-sky>
// fills its parent. A sibling <svg data-constellation> gets the star lines.
(() => {
  // J2000 right ascension and declination in degrees, and visual magnitude.
  const STARS = {
    γ: [122.383, -47.337, 1.75], δ: [131.176, -54.709, 1.96], κ: [140.528, -55.011, 2.48],
    φ: [149.216, -54.568, 3.52], μ: [161.692, -49.42, 2.69], p: [159.325, -48.226, 3.84],
    q: [153.684, -42.122, 3.85], ψ: [142.675, -40.467, 3.6], λ: [136.999, -43.433, 2.21],
    ο: [130.073, -52.922, 3.6], b: [130.157, -46.649, 3.77], c: [136.039, -47.098, 3.75],
  };
  const LINES = ["γδ", "δκ", "κφ", "φμ", "μp", "pq", "qψ", "ψλ", "λγ"];
  const BASE = [7, 11, 22];
  const GLOW = [[70, 96, 190], [120, 80, 170], [50, 120, 170], [190, 120, 110]];
  const CELL = 8;
  const clamp = (v) => Math.max(0, Math.min(1, v));

  const draw = (canvas) => {
    const box = canvas.parentElement;
    const W = box.clientWidth, H = box.clientHeight;
    if (!W || !H) return;
    const ratio = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = W * ratio;
    canvas.height = H * ratio;
    const g = canvas.getContext("2d");
    const svg = box.querySelector("[data-constellation]");
    const narrow = W < 861;
    const band = canvas.dataset.sky === "band";

    let seed = Number(canvas.dataset.seed || 7);
    const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
    const bell = () => rand() + rand() + rand() + rand() - 2;

    const scale = narrow ? (W - 70) / 27 : Math.min((W * 0.42) / 27, (H * 0.6) / 17);
    const cx = narrow ? W / 2 : W * 0.745;
    const cy = band ? H * 0.4 : narrow ? H * 0.79 : H * 0.47;
    const place = ([ra, dec]) => [
      cx - (ra - 142) * Math.cos((dec * Math.PI) / 180) * scale, cy - (dec + 48.5) * scale];
    const tilt = -0.42;
    const span = Math.hypot(W, H);
    const spread = band ? Math.max(H, 420) : H;
    const along = (t, o) => [
      cx + t * Math.cos(tilt) - o * Math.sin(tilt), cy + t * Math.sin(tilt) + o * Math.cos(tilt)];
    // Keep the sky dark behind the text, and let it end in the page colour.
    const fade = (x, y) => {
      const text = band ? (narrow ? 0.5 : 0.85) : narrow ? clamp(0.15 + y / (H * 0.8)) : clamp(0.15 + (x / (W * 0.6)) * 0.85);
      const rise = canvas.dataset.rise ? clamp(y / 220) : 1;
      return text * rise * clamp((H - y) / Math.min(200, H * 0.6));
    };

    // Sum the glow in floating point on a coarse grid, then interpolate and
    // dither. Stacked canvas gradients would show 8-bit banding here.
    const cols = Math.ceil(W / CELL) + 2, rows = Math.ceil(H / CELL) + 2;
    const grid = new Float32Array(cols * rows * 3);
    for (let i = 0; i < (narrow ? 26 : 70); i++) {
      const t = (rand() - 0.5) * span;
      const [x, y] = along(t, bell() * spread * 0.16);
      const radius = 90 + rand() * 230;
      const colour = GLOW[i % 7 === 0 ? 3 : i % 3];
      for (let r = Math.max(0, Math.floor((y - radius) / CELL)); r < Math.min(rows, (y + radius) / CELL); r++) {
        for (let c = Math.max(0, Math.floor((x - radius) / CELL)); c < Math.min(cols, (x + radius) / CELL); c++) {
          const near = 1 - Math.hypot(c * CELL - x, r * CELL - y) / radius;
          if (near <= 0) continue;
          const power = near * near * (3 - 2 * near) * 0.075;
          for (let k = 0; k < 3; k++) grid[(r * cols + c) * 3 + k] += colour[k] * power;
        }
      }
    }
    const plate = document.createElement("canvas");
    plate.width = W;
    plate.height = H;
    const pg = plate.getContext("2d");
    const image = pg.createImageData(W, H);
    for (let y = 0, at = 0; y < H; y++) {
      const r = (y / CELL) | 0, fy = y / CELL - r;
      for (let x = 0; x < W; x++, at += 4) {
        const c = (x / CELL) | 0, fx = x / CELL - c;
        const i = (r * cols + c) * 3, j = i + cols * 3;
        const light = fade(x, y), noise = Math.random() + Math.random() - 1;
        for (let k = 0; k < 3; k++) {
          const top = grid[i + k] * (1 - fx) + grid[i + 3 + k] * fx;
          const low = grid[j + k] * (1 - fx) + grid[j + 3 + k] * fx;
          image.data[at + k] = BASE[k] + (top * (1 - fy) + low * fy) * light + noise + 0.5;
        }
        image.data[at + 3] = 255;
      }
    }
    pg.putImageData(image, 0, 0);
    g.drawImage(plate, 0, 0, canvas.width, canvas.height);
    g.scale(ratio, ratio);

    for (let i = 0; i < (W * H) / 210; i++) {
      const [x, y] = rand() < 0.72
        ? along((rand() - 0.5) * span * 1.1, bell() * spread * 0.24) : [rand() * W, rand() * H];
      const bright = rand() ** 9;
      const alpha = (0.16 + rand() * 0.34 + bright * 0.4) * (0.25 + 0.75 * fade(x, y)) * clamp((H - y) / 80)
        * (canvas.dataset.rise ? clamp(y / 160) : 1);
      g.fillStyle = `hsla(218, 80%, 88%, ${alpha})`;
      g.beginPath();
      g.arc(x, y, 0.35 + rand() * 0.4 + bright, 0, 7);
      g.fill();
    }
    if (!svg) return;

    for (const star of Object.values(STARS)) {
      const [x, y] = place(star);
      const size = (5.2 - star[2]) * 1.15;
      const halo = g.createRadialGradient(x, y, 0, x, y, size * 7);
      halo.addColorStop(0, "#cfe0ffcc");
      halo.addColorStop(0.18, "#9dbcff55");
      halo.addColorStop(1, "#9dbcff00");
      g.fillStyle = halo;
      g.fillRect(x - size * 7, y - size * 7, size * 14, size * 14);
      g.fillStyle = "#fff";
      g.beginPath();
      g.arc(x, y, size * 0.72, 0, 7);
      g.fill();
    }
    svg.setAttribute("viewBox", `0 0 ${W} ${H}`);
    svg.innerHTML = LINES.map((pair) => {
      const [a, b] = [...pair].map((name) => place(STARS[name]));
      const length = Math.hypot(b[0] - a[0], b[1] - a[1]);
      const ux = ((b[0] - a[0]) / length) * 14, uy = ((b[1] - a[1]) / length) * 14;
      return `<line x1="${a[0] + ux}" y1="${a[1] + uy}" x2="${b[0] - ux}" y2="${b[1] - uy}"/>`;
    }).join("");
  };

  // Draw once the fonts have settled the layout, then again whenever the box
  // changes size, so the sky is never stretched.
  const ready = document.fonts ? document.fonts.ready : Promise.resolve();
  ready.then(() => document.querySelectorAll("canvas[data-sky]").forEach((canvas) => {
    const box = canvas.parentElement;
    let size, timer;
    const update = () => {
      const now = `${box.clientWidth} ${box.clientHeight}`;
      if (now === size) return;
      size = now;
      draw(canvas);
    };
    update();
    new ResizeObserver(() => {
      clearTimeout(timer);
      timer = setTimeout(update, 120);
    }).observe(box);
  }));
})();
