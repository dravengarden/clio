(() => {
  // Recorded runs of one command against a demo service.
  const REFUSED = "connection refused";
  const SCENES = {
    complete: { tab: "All intact", coverage: "complete", exit: 0,
      sources: [["disk", "read in full", true]],
      verdict: "34 errors. Nothing is known to be missing." },
    fallback: { tab: "Backend down", coverage: "complete", exit: 0,
      sources: [["victorialogs", REFUSED, false], ["disk", "read in full", true]],
      verdict: "34 errors. The local copy answered in full." },
    partial: { tab: "Damaged file", coverage: "partial", exit: 3,
      sources: [["disk", "1 unreadable or damaged file", false]],
      verdict: "At least 34 errors. One file could not be read." },
    unverified: { tab: "Remote only", coverage: "unverified", exit: 3,
      sources: [["gateway", "cannot prove completeness", false]],
      verdict: "3 errors reported. There may be more." },
    unavailable: { tab: "Nothing reachable", coverage: "unavailable", exit: 1,
      sources: [["victorialogs", REFUSED, false]],
      verdict: "No answer. That does not mean no errors." },
  };
  const term = document.querySelector("[data-evidence]");
  if (term) {
    const tabs = Object.entries(SCENES)
      .map(([name, scene]) => `<button type="button" data-scene="${name}">${scene.tab}</button>`).join("");
    term.innerHTML = `<div class="term-tabs" role="group" aria-label="What happened to the evidence">${tabs}</div>
      <p class="command"><span>$</span> vela query --service checkout --level error</p>
      <div class="result" aria-live="polite"></div>`;
    const show = (name) => {
      const { sources, verdict, coverage, exit } = SCENES[name];
      term.dataset.coverage = coverage;
      term.querySelectorAll("button").forEach((button) => {
        button.setAttribute("aria-pressed", String(button.dataset.scene === name));
      });
      const rows = sources.map(([source, state, ok]) =>
        `<li class="${ok ? "ok" : "bad"}"><b>${source}</b><span>${state}</span></li>`).join("");
      term.querySelector(".result").innerHTML = `<ul>${rows}</ul><p class="verdict">${verdict}</p>
        <p class="meta"><span class="value">coverage: ${coverage}</span><span>exit ${exit}</span></p>`;
    };
    term.addEventListener("click", (event) => {
      const button = event.target.closest("[data-scene]");
      if (button) show(button.dataset.scene);
    });
    show("fallback");
  }

  document.querySelectorAll("[data-tabs]").forEach((group) => {
    const tabs = [...group.querySelectorAll("[role=tab]")];
    const select = (tab) => tabs.forEach((other) => {
      const on = other === tab;
      other.setAttribute("aria-selected", String(on));
      other.tabIndex = on ? 0 : -1;
      document.getElementById(other.getAttribute("aria-controls")).hidden = !on;
    });
    tabs.forEach((tab, index) => {
      tab.addEventListener("click", () => select(tab));
      tab.addEventListener("keydown", (event) => {
        const step = { ArrowDown: 1, ArrowRight: 1, ArrowUp: -1, ArrowLeft: -1 }[event.key];
        if (!step) return;
        event.preventDefault();
        const next = tabs[(index + step + tabs.length) % tabs.length];
        select(next);
        next.focus();
      });
    });
  });

  document.querySelectorAll("[data-copy]").forEach((button) => {
    button.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(button.parentElement.querySelector("pre").textContent.trim());
        button.textContent = "Copied";
      } catch {
        button.textContent = "Copy failed";
      }
      window.setTimeout(() => { button.textContent = "Copy"; }, 1600);
    });
  });

  // The page menu stays open beside the text and folds above it on small screens.
  const menu = document.querySelector("[data-menu]");
  if (menu) {
    const wide = window.matchMedia("(min-width: 901px)");
    const fit = () => { menu.open = wide.matches; };
    wide.addEventListener("change", fit);
    fit();
    const current = menu.querySelector("[aria-current]");
    const column = menu.closest(".doc-menu");
    if (wide.matches && current) column.scrollTop = current.offsetTop - column.clientHeight / 2;
  }

  const toc = [...document.querySelectorAll(".toc li a")];
  if (toc.length) {
    const marks = toc.map((link) => document.getElementById(decodeURIComponent(link.hash.slice(1))));
    const follow = () => {
      let at = 0;
      marks.forEach((mark, index) => { if (mark.getBoundingClientRect().top < 140) at = index; });
      toc.forEach((link, index) => link.classList.toggle("here", index === at));
    };
    window.addEventListener("scroll", follow, { passive: true });
    follow();
  }

  const dialog = document.querySelector("[data-search-dialog]");
  if (!dialog) return;
  const base = `${document.body.dataset.root}docs/`;
  const input = dialog.querySelector("input");
  const list = dialog.querySelector("ol");
  const note = (text) => {
    const item = document.createElement("li");
    item.className = "empty";
    item.textContent = text;
    list.replaceChildren(item);
  };
  let sections;
  const search = () => {
    const words = input.value.toLowerCase().split(/\s+/).filter(Boolean);
    list.replaceChildren();
    if (!words.length || !sections) return;
    const found = sections.map((entry) => {
      const heading = `${entry.h} ${entry.p}`.toLowerCase();
      const text = entry.x.toLowerCase();
      // Current reference pages rank above historical design records.
      let score = entry.u.startsWith("design/") ? -4 : 0;
      for (const word of words) {
        const strong = heading.includes(word);
        const weak = text.includes(word);
        if (!strong && !weak) return null;
        score += (strong ? 6 : 0) + (weak ? 1 : 0);
      }
      return { entry, score, at: Math.max(0, text.indexOf(words[0]) - 40) };
    }).filter(Boolean).sort((a, b) => b.score - a.score).slice(0, 12);
    if (!found.length) note("No matching section. Try fewer words.");
    for (const { entry, at } of found) {
      const item = document.createElement("li");
      const link = document.createElement("a");
      const title = document.createElement("strong");
      const text = document.createElement("span");
      link.href = base + entry.u;
      title.textContent = entry.h === entry.p ? entry.h : `${entry.h} · ${entry.p}`;
      text.textContent = (at ? "…" : "") + entry.x.slice(at, at + 130);
      link.append(title, text);
      item.append(link);
      list.append(item);
    }
  };
  const open = async () => {
    dialog.showModal();
    input.select();
    try {
      if (!sections) {
        const response = await fetch(`${base}search.json`);
        if (!response.ok) throw new Error(response.statusText);
        sections = await response.json();
      }
      search();
    } catch {
      note("Search could not load. Reload the page to try again.");
    }
  };
  input.addEventListener("input", search);
  dialog.addEventListener("click", (event) => {
    if (event.target === dialog || event.target.closest("a")) dialog.close();
  });
  dialog.addEventListener("keydown", (event) => {
    const links = [...list.querySelectorAll("a")];
    if (event.key === "Enter" && event.target === input && links[0]) links[0].click();
    const step = { ArrowDown: 1, ArrowUp: -1 }[event.key];
    if (!step || !links.length) return;
    event.preventDefault();
    const next = links.indexOf(document.activeElement) + step;
    (next < 0 ? input : links[Math.min(next, links.length - 1)]).focus();
  });
  document.querySelectorAll("[data-search-open]").forEach((button) => button.addEventListener("click", open));
  document.addEventListener("keydown", (event) => {
    if (event.key !== "/" || dialog.open || event.ctrlKey || event.metaKey) return;
    if (/^(INPUT|TEXTAREA)$/.test(event.target.tagName)) return;
    event.preventDefault();
    open();
  });
})();
