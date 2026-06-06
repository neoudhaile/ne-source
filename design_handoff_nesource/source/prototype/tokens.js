// Design tokens for the Ne'Source prototype (Linear-modern direction).
// Density and accent are tweakable; everything else stays consistent.
window.NS_TOKENS = (() => {
  const ACCENTS = {
    violet: { c: '#7B6CF6', dark: '#5849C7', soft: '#1F1A39', text: '#A99CFF' },
    blue:   { c: '#5B8DF7', dark: '#3B6FE0', soft: '#15203C', text: '#8AB0FF' },
    teal:   { c: '#3FCFB5', dark: '#27A893', soft: '#0E2B27', text: '#5FE5CB' },
    coral:  { c: '#F58A6C', dark: '#D86A4F', soft: '#321A14', text: '#FFA88E' },
  };

  const DENSITIES = {
    compact: { row: 8,  pad: 14, font: 12.5, gap: 10 },
    regular: { row: 10, pad: 18, font: 13,   gap: 14 },
    comfy:   { row: 14, pad: 22, font: 13.5, gap: 18 },
  };

  // Theme tokens for the LN/dark scheme.
  function theme(accent = 'violet', density = 'regular') {
    const a = ACCENTS[accent] || ACCENTS.violet;
    const d = DENSITIES[density] || DENSITIES.regular;
    return {
      bg:        '#08090A',
      panel:     '#0E0F11',
      sub:       '#131416',
      hover:     '#1A1B1E',
      hoverHi:   '#22232A',
      line:      '#1F2024',
      lineSoft:  '#181A1D',
      text:      '#EEF0F3',
      textDim:   '#9BA0AB',
      textMute:  '#5D6370',
      accent:    a.c,
      accentDk:  a.dark,
      accentSoft:a.soft,
      accentTx:  a.text,
      green:     '#3FCF8E',
      greenSoft: '#0E2820',
      amber:     '#F2B544',
      amberSoft: '#2A1F0C',
      red:       '#F26D6D',
      redSoft:   '#2A1010',
      blue:      '#5E9CF7',
      blueSoft:  '#0F1A2B',
      cyan:      '#5BE9D3',
      cyanSoft:  '#0C2426',
      pink:      '#F58AD0',
      sans:      "'Inter Tight', 'Inter', -apple-system, BlinkMacSystemFont, system-ui, sans-serif",
      mono:      "'JetBrains Mono', ui-monospace, Menlo, monospace",
      density: d,
      accentName: accent,
    };
  }

  return { ACCENTS, DENSITIES, theme };
})();
