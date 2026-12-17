
use("shop");
// create the orders collection
db.orders.drop();

db.orders.insertOne({
  customerId: 123,
  status: "created",
  total: 42.5
});
 
db.orders.updateOne(
  { customerId: 123 },
  { $set: { status: "paid" } }
);

db.orders.insertOne({
  customerId: 123,
  status: "created",
  total: 42.5
});

// Enable Change Streams on the orders collection
db.runCommand({ collMod: "orders", 
                preview:true,
                enableChangeStream: {preAndPost:true} });