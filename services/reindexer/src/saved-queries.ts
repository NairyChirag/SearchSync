/** Typical searches, which must keep working when the mapping changes. */
export const savedQueries: Record<string, Record<string, unknown>> = {
  "active products, cheapest first": {
    query: { bool: { filter: [{ term: { status: "active" } }] } },
    sort: [{ price_minor: "asc" }, { product_id: "asc" }],
  },
  "words in several fields": {
    query: {
      multi_match: {
        query: "wooden kettle lamp box",
        type: "cross_fields",
        fields: ["title^3", "description", "seller_name", "category_names"],
      },
    },
  },
  "price range and seller rating": {
    query: {
      bool: {
        filter: [
          { range: { price_minor: { gte: 1_000, lte: 10_000 } } },
          { range: { seller_rating: { gte: 3 } } },
        ],
      },
    },
    sort: [{ seller_rating: "desc" }, { product_id: "asc" }],
  },
  "products that have a seller and a category, with facets": {
    query: { bool: { filter: [{ exists: { field: "category_ids" } }] } },
    aggs: {
      sellers: { terms: { field: "seller_id" } },
      seller_names: { terms: { field: "seller_name.raw" } },
      categories: { terms: { field: "category_ids" } },
      category_names: { terms: { field: "category_names.raw" } },
    },
  },
};
