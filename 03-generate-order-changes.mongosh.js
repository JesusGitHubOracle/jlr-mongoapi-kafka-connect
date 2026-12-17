const orders = db.getSiblingDB("shop").getCollection("orders");
const orderId = new ObjectId().toHexString();

const insert = orders.insertOne({
  orderId,
  customer: "Demo Customer",
  total: 125,
  status: "NEW",
  createdAt: new Date()
});

if (!insert.acknowledged) {
  throw new Error("Order insert was not acknowledged.");
}

print("Test order ID: " + orderId);

const update = orders.updateOne(
  { _id: insert.insertedId },
  { $set: { status: "PAID" } }
);

if (!update.acknowledged || update.modifiedCount !== 1) {
  throw new Error("Expected to update one test order: " + orderId);
}

print("Order status changed from NEW to PAID.");
