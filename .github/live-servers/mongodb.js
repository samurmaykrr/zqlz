// The health check: starts the replica set, then adds what the objects panel's live test looks for.
// It runs every few seconds, so each step is safe to repeat.
try {
  rs.status();
} catch (error) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "127.0.0.1:27017" }] });
}
if (!db.hello().isWritablePrimary) quit(1);

const catalog = db.getSiblingDB("catalog_test");
if (!catalog.getCollectionNames().includes("order_view")) {
  catalog.orders.insertOne({ status: "open" });
  catalog.orders.createIndex({ status: 1 });
  catalog.createView("order_view", "orders", []);
}
