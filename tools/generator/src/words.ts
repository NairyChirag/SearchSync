import { pick, type Random } from "./random.ts";

const list = (words: string): string[] => words.split(",").map((word) => word.trim());

/** Top-level categories. */
export const departments = list(
  `Home & Kitchen, Garden & Patio, Office & Study, Sports & Trail, Tools & Workshop,
  Toys & Games, Travel & Luggage, Pets & Animals, Craft & Hobby, Bath & Laundry,
  Lighting & Decor, Music & Sound`,
);

const categoryQualifiers = list(
  `Compact, Folding, Handmade, Vintage, Modern, Outdoor, Indoor, Rustic, Portable, Heavy-Duty,
  Lightweight, Reusable, Decorative, Stackable, Waterproof, Insulated, Wall-Mounted, Cordless,
  Adjustable, Travel-Size, Extra-Large, Small-Space, Everyday, Premium, Budget, Seasonal, Winter,
  Summer, Beginner, Professional, Family, Children's, Minimalist, Patterned, Natural, Recycled,
  Replacement, Classic, Gift, Quiet`,
);

const categoryNouns = list(
  `Kettles, Lanterns, Desk Lamps, Backpacks, Storage Boxes, Cushions, Blankets, Chairs, Stools,
  Side Tables, Bookcases, Mugs, Serving Bowls, Cutting Boards, Frying Pans, Baking Tins,
  Water Bottles, Lunch Boxes, Notebooks, Pencil Cases, Planters, Watering Cans, Hand Tools,
  Toolboxes, Workbenches, Tents, Sleeping Bags, Yoga Mats, Skipping Ropes, Board Games,
  Jigsaw Puzzles, Building Blocks, Pet Beds, Feeding Bowls, Leads & Harnesses, Yarn & Thread,
  Paint Brushes, Sketchbooks, Towels, Laundry Baskets, Shower Caddies, Wall Clocks, Mirrors,
  Picture Frames, Candles, Rugs, Curtains, Headphones, Speakers, Music Stands, Suitcases,
  Packing Cubes, Umbrellas, Coat Racks, Doormats`,
);

/** Every distinct name for a category below the top level. */
export const categoryNames = categoryQualifiers.flatMap((qualifier) =>
  categoryNouns.map((noun) => `${qualifier} ${noun}`),
);

const syllableStarts = list(
  "b, br, d, dr, f, fl, g, gl, h, k, l, m, n, p, qu, r, s, st, t, tr, v, w, z",
);
const syllableEnds = list("a, an, ar, e, el, en, er, i, il, in, o, ol, on, or, u, um, une, ay");
const sellerKinds = list(
  `Trading, Goods, Supply, Workshop, Outfitters, Mercantile, Makers, Market, Store, Collective,
  Home, Imports, Crafts, Depot, Studio, Provisions`,
);

/** A made-up word such as "Velmoran", used for sellers and product lines. */
export function inventedName(random: Random): string {
  let name = "";
  for (let i = 0; i < 3; i++) name += pick(random, syllableStarts) + pick(random, syllableEnds);
  return name.charAt(0).toUpperCase() + name.slice(1);
}

export const sellerName = (random: Random): string =>
  `${inventedName(random)} ${pick(random, sellerKinds)}`;

const nouns = list(
  `kettle, lantern, desk lamp, backpack, storage box, cushion, throw blanket, armchair, bar stool,
  side table, bookcase, travel mug, serving bowl, cutting board, frying pan, loaf tin, water bottle,
  lunch box, notebook, pencil case, planter, watering can, hand trowel, screwdriver set, toolbox,
  workbench, two-person tent, sleeping bag, yoga mat, skipping rope, board game, jigsaw puzzle,
  building block set, dog bed, cat scratcher, feeding bowl, bird feeder, yarn bundle,
  paint brush set, sketchbook, bath towel, laundry basket, shower caddy, wall clock, hallway mirror,
  picture frame, candle holder, area rug, blackout curtain, headphone stand, bookshelf speaker,
  music stand, cabin suitcase, packing cube set, umbrella, coat rack, doormat, spice rack, teapot,
  coffee grinder, mixing bowl, bread bin, wine rack, magazine holder, monitor riser, cable organiser,
  footrest, camp stove, hammock, picnic basket, cool bag, bike pannier, head torch, garden kneeler,
  plant stand, hose reel, tape measure, spirit level, sewing box, knitting needle set, easel,
  marble run, kite, spinning top, wooden train, bath mat, soap dish, drying rack, ironing board,
  door hook, key cabinet, floor lamp, string lights, vase, wash bag, luggage strap, rain cover`,
);

const adjectives = list(
  `compact, folding, sturdy, slimline, stackable, lightweight, oversized, adjustable, handmade,
  weatherproof, reversible, insulated, quilted, ribbed, tapered, curved, modular, portable,
  low-profile, wide-mouth, double-walled, hand-finished, collapsible, padded, freestanding,
  space-saving, heavy-duty, rustic, minimalist, geometric`,
);

const materials = list(
  `walnut, oak, bamboo, beech, ash, cork, rattan, linen, cotton, wool, felt, canvas, leather, denim,
  jute, ceramic, stoneware, enamel, glass, porcelain, steel, aluminium, brass, copper, cast-iron,
  silicone, recycled-plastic, birch, terracotta, slate`,
);

const colours = list(
  `slate blue, forest green, charcoal, ivory, mustard, terracotta red, dusty pink, navy, sage, sand,
  burgundy, teal, warm grey, matte black, off-white, copper, lavender, olive, coral, midnight blue,
  honey, plum, mint, rust, pearl`,
);

const features = list(
  `a soft-touch handle, rounded corners, a removable lid, a hidden pocket, non-slip feet,
  a carry strap, brass fittings, a magnetic clasp, a lockable hinge, reinforced seams,
  a wipe-clean lining, an integrated hook, a fold-flat base, a pour spout, a quick-release buckle,
  cushioned edges, a silent mechanism, an extra compartment, a drip tray, measurement markings,
  a double-stitched hem, a tilting head, a cable channel, ventilation slots, a dust cover`,
);

const rooms = list(
  `the kitchen, a small flat, the hallway, a home office, the garden shed, a child's bedroom,
  the living room, the campsite, a shared studio, the utility room, a narrow balcony, the workshop,
  a guest room, the classroom, a camper van, the reading corner`,
);

const activities = list(
  `weekend trips, slow breakfasts, school runs, long commutes, rainy afternoons, family gatherings,
  late-night study, spring planting, quick repairs, picnics by the lake, morning stretches,
  moving house, craft evenings, batch cooking, festival season, quiet reading`,
);

const people = list(
  `first-time buyers, busy parents, keen gardeners, students, frequent travellers, careful collectors,
  weekend hikers, home cooks, patient hobbyists, dog owners, new homeowners, night owls`,
);

const care = list(
  `wipe with a damp cloth, hand wash in cool water, brush off loose dirt once dry,
  machine wash on a gentle cycle, oil lightly twice a year, keep away from direct sunlight,
  air dry before storing, polish with a soft cloth, rinse after each use, store flat when not in use`,
);

/** One sentence each, at most about 120 characters. */
const sentences: ((random: Random, noun: string) => string)[] = [
  (r, noun) => `This ${pick(r, adjectives)} ${noun} is built for ${pick(r, activities)}.`,
  (r) => `The ${pick(r, materials)} body is finished in ${pick(r, colours)} and ages well.`,
  (r) => `It comes with ${pick(r, features)} and ${pick(r, features)}.`,
  (r) => `Sized to suit ${pick(r, rooms)}, it also works well in ${pick(r, rooms)}.`,
  (r) => `Popular with ${pick(r, people)} who want something ${pick(r, adjectives)}.`,
  (r) => `To clean, ${pick(r, care)}.`,
  (r) => `It measures ${10 + Math.floor(r() * 90)} by ${10 + Math.floor(r() * 60)} cm.`,
  (r) => `Weighs ${100 + 10 * Math.floor(r() * 490)} g, packaging not included.`,
  (r) => `Matches the ${pick(r, colours)} and ${pick(r, colours)} pieces in the same range.`,
  (_r, noun) => `Each ${noun} is checked by hand before it leaves the workshop.`,
  (r) => `The ${pick(r, materials)} trim is replaceable, and spare parts are sold separately.`,
  (r) => `Arrives ready to use, with a spare ${pick(r, materials)} fitting in the box.`,
  (r) => `A thoughtful gift for ${pick(r, people)}, and just as handy for ${pick(r, activities)}.`,
  (r) => `Buyers often mention ${pick(r, features)} as the detail they like most.`,
  (r) => `Small variations in the ${pick(r, materials)} are normal and make each piece unique.`,
  (r) => `Designed around ${pick(r, features)}, so it stays practical in ${pick(r, rooms)}.`,
];

export interface ProductText {
  title: string;
  description: string;
}

export function productText(random: Random): ProductText {
  const noun = pick(random, nouns);
  const words = [inventedName(random), pick(random, adjectives), pick(random, materials), noun];
  if (random() < 0.4) words.push("with", pick(random, features));
  return {
    title: `${words.join(" ")}, ${pick(random, colours)}`,
    description: productDescription(random, noun),
  };
}

function productDescription(random: Random, noun: string): string {
  const targetLength = 300 + random() * 200;
  // An odd step visits all 16 sentence shapes before repeating one.
  let shape = Math.floor(random() * sentences.length);
  const step = 1 + 2 * Math.floor(random() * (sentences.length / 2));
  let text = "";
  while (text.length < targetLength) {
    const sentence = sentences[shape % sentences.length] as (typeof sentences)[number];
    text += (text && " ") + sentence(random, noun);
    shape += step;
  }
  return text;
}
