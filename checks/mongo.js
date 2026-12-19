const sales = db.getSiblingDB("sales");
for (const [collection, grain, limit] of [
    ["products", "product", 10], ["customers", "customer", 10],
    ["periods", "month", 12], ["stores", "store", 5],
    ["suppliers", "supplier", 5], ["quality", "product", 3]
]) {
    print(collection, sales[collection].countDocuments({}));
    printjson(sales[collection].find({grain}).sort({row_id: 1}).limit(limit).toArray());
}
