#set par(justify: false, leading: 0.62em)
#set table(
  stroke: 0.5pt + rgb("#cbd5e1"),
  inset: (x: 5pt, y: 4pt),
  fill: (x, y) => if y == 0 { rgb("#e8eef7") },
)
#show table: set text(size: 8.2pt)
#show table: set par(leading: 0.5em, justify: false)
#show table.cell.where(y: 0): set text(weight: "bold")
#show heading.where(level: 1): set text(fill: rgb("#1e3a8a"))
#show heading.where(level: 2): set text(fill: rgb("#1e40af"))
#show heading.where(level: 3): set text(fill: rgb("#334155"))
#show raw: set text(font: "IBM Plex Mono", size: 0.92em)
#show strike: set text(fill: rgb("#64748b"))
