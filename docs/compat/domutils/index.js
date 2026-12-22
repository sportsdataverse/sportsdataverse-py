// Cheerio-select 2 and css-select 5 expect the legacy predicates on domutils.
// The patched 4.x implementation delegates them to domhandler. Remove this
// resolution when both consumers import their predicates directly.
export * from "domutils";
export { isTag, isCDATA, isText, isComment, isDocument, hasChildren } from "domhandler";
