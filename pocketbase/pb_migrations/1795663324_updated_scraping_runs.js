/// <reference path="../pb_data/types.d.ts" />
migrate((app) => {
  const collection = app.findCollectionByNameOrId("pbc_3432766779")

  // add field
  collection.fields.addAt(13, new Field({
    "autogeneratePattern": "",
    "help": "",
    "hidden": false,
    "id": "text3163973082",
    "max": 0,
    "min": 0,
    "name": "actor_type",
    "pattern": "",
    "presentable": false,
    "primaryKey": false,
    "required": false,
    "system": false,
    "type": "text"
  }))

  // add field
  collection.fields.addAt(14, new Field({
    "autogeneratePattern": "",
    "help": "",
    "hidden": false,
    "id": "text2607505338",
    "max": 0,
    "min": 0,
    "name": "account_id",
    "pattern": "",
    "presentable": false,
    "primaryKey": false,
    "required": false,
    "system": false,
    "type": "text"
  }))

  // add field
  collection.fields.addAt(15, new Field({
    "help": "",
    "hidden": false,
    "id": "json406758945",
    "maxSize": 0,
    "name": "input_config",
    "presentable": false,
    "required": false,
    "system": false,
    "type": "json"
  }))

  // add field
  collection.fields.addAt(16, new Field({
    "help": "",
    "hidden": false,
    "id": "json2713934521",
    "maxSize": 0,
    "name": "output_data",
    "presentable": false,
    "required": false,
    "system": false,
    "type": "json"
  }))

  // add field
  collection.fields.addAt(17, new Field({
    "help": "",
    "hidden": false,
    "id": "number2984676194",
    "max": null,
    "min": null,
    "name": "cookie_count",
    "onlyInt": false,
    "presentable": false,
    "required": false,
    "system": false,
    "type": "number"
  }))

  // add field
  collection.fields.addAt(18, new Field({
    "autogeneratePattern": "",
    "help": "",
    "hidden": false,
    "id": "text1537458942",
    "max": 0,
    "min": 0,
    "name": "auth_status",
    "pattern": "",
    "presentable": false,
    "primaryKey": false,
    "required": false,
    "system": false,
    "type": "text"
  }))

  return app.save(collection)
}, (app) => {
  const collection = app.findCollectionByNameOrId("pbc_3432766779")

  // remove field
  collection.fields.removeById("text3163973082")

  // remove field
  collection.fields.removeById("text2607505338")

  // remove field
  collection.fields.removeById("json406758945")

  // remove field
  collection.fields.removeById("json2713934521")

  // remove field
  collection.fields.removeById("number2984676194")

  // remove field
  collection.fields.removeById("text1537458942")

  return app.save(collection)
})
