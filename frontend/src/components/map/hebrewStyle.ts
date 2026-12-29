/** Turns the labels of an OpenMapTiles style (OpenFreeMap) to Hebrew. */
export interface StyleLike { layers: { id: string; layout?: Record<string, unknown>; [key: string]: unknown }[] }

// The first of these that is not written in Arabic letters, which sort from
// U+0600, after Hebrew and Latin. Every field is checked: in the source some
// "Latin" names are Arabic too. With none left, the place has no label.
// The region caption of the Palestinian territories (iso_a2 PS, carried by that
// one label) is hidden by the site owner's choice; its towns keep their names.
export const HEBREW_NAME = [
  "case",
  ["==", ["get", "iso_a2"], "PS"], "",
  ...["name:he", "name", "name:en", "name:latin"].flatMap((field) => [
    ["all", ["has", field], ["<", ["to-string", ["get", field]], "\u0600"]], ["get", field],
  ]),
  "",
];

export function inHebrew<T extends StyleLike>(style: T): T {
  return {
    ...style,
    layers: style.layers.map((l) => {
      const field = l.layout?.["text-field"];
      // Road numbers and the like carry no name and stay as they are.
      if (!field || !JSON.stringify(field).includes("name")) return l;
      return { ...l, layout: { ...l.layout, "text-field": HEBREW_NAME } };
    }),
  };
}

/** House numbers, which the ready-made styles leave out although the data has them. */
export function withHouseNumbers<T extends StyleLike>(style: T): T {
  return {
    ...style,
    layers: [...style.layers, {
      id: "house-numbers", type: "symbol", source: "openmaptiles", "source-layer": "housenumber", minzoom: 16,
      layout: { "text-field": ["get", "housenumber"], "text-font": ["Noto Sans Regular"], "text-size": 11 },
      paint: { "text-color": "#6b6259", "text-halo-color": "#ffffff", "text-halo-width": 1 },
    }],
  };
}
