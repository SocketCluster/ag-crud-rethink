const rethinkdbdash = require('rethinkdbdash');
const AccessController = require('./access-controller');
const Cache = require('./cache');
const AsyncStreamEmitter = require('async-stream-emitter');
const jsonStableStringify = require('json-stable-stringify');
const { constructTransformedRethinkQuery } = require('./query-transformer');
const { validateQuery, getOwnProperty, createModelValidator, typeBuilder } = require('./validate');
const errors = require('./errors');

// Errors which mean the database is unreachable or not yet ready rather than that the
// query was wrong, so the operation is worth retrying.
function isConnectionError(error) {
  if (!error) return false;
  if (error.name === 'ReqlDriverError') return error.isOperational === true;
  return error.name === 'ReqlOpFailedError' || error.name === 'ReqlOpIndeterminateError';
}

let AGCRUDRethink = function (options) {
  AsyncStreamEmitter.call(this);

  this.options = Object.assign({}, options);

  if (!this.options.schema) {
    this.options.schema = {};
  }

  this.modelValidators = {};
  this.schema = this.options.schema;
  this.rethink = rethinkdbdash({
    // Caps the driver's reconnection backoff at 2^maxExponent seconds.
    maxExponent: 3,
    ...this.options.databaseOptions
  });
  this.options.rethink = this.rethink;
  this.maxErrorCount = this.options.maxErrorCount ?? 100;
  this.maxMultiPublish = this.options.maxMultiPublish ?? 20;
  // The amount of time to wait after creating a database or table before
  // checking for (and cleaning up) duplicates which may have been created
  // concurrently by other workers.
  this.schemaSettlementDelay = this.options.schemaSettlementDelay ?? 3000;
  // How long to wait before retrying init() or waitForConnection() while the
  // database is unreachable or not yet ready; 0 fails immediately instead.
  this.connectRetryDelay = this.options.connectRetryDelay ?? 5000;

  this.channelPrefix = 'crud>';

  if (!this.options.defaultPageSize) {
    this.options.defaultPageSize = 10;
  }
  
  this._foreignViews = {};
  this._typeRelations = {};

  if (this.options.clientErrorMapper) {
    this.clientErrorMapper = this.options.clientErrorMapper;
  } else {
    this.clientErrorMapper = (error) => error;
  }

  for (let modelName of Object.keys(this.schema)) {
    let modelSchema = this.schema[modelName];
    let modelSchemaViews = modelSchema.views || {};
    let relations = modelSchema.relations || {};

    for (let viewName of Object.keys(modelSchemaViews)) {
      let viewSchema = modelSchemaViews[viewName];
      let paramFields = viewSchema.paramFields || [];

      let foreignAffectingFieldsMap = viewSchema.foreignAffectingFields || {};
      for (let type of Object.keys(foreignAffectingFieldsMap)) {
        if (!this.schema[type]) {
          throw new Error(
            `The ${type} model does not exist so it cannot be declared as a key of foreignAffectingFields on the ${
              viewName
            } view on the ${modelName} model.`
          );
        }

        let modelFields = this.schema[type].fields || {};
        let modelRelations = relations[type] || {};

        for (let fieldName of paramFields) {
          let foreignModelHasParamField = modelFields.hasOwnProperty(fieldName);
          let foreignRelationHasParamField = modelRelations.hasOwnProperty(fieldName);

          if (!foreignModelHasParamField && !foreignRelationHasParamField) {
            throw new Error(
              `The ${type} model does not have a matching ${
                fieldName
              } field so it cannot be used as a foreignAffectingFields model for the ${
                viewName
              } view which is defined on the ${modelName} model. Also, the ${
                fieldName
              } field could not be derived from a relation defined on the ${
                modelName
              } model.`
            );
          }
        }

        let affectingFields = foreignAffectingFieldsMap[type];

        if (!this._foreignViews[type]) {
          this._foreignViews[type] = {};
        }
        if (!this._foreignViews[type][modelName]) {
          this._foreignViews[type][modelName] = {};
        }
        this._foreignViews[type][modelName][viewName] = {
          paramFields,
          affectingFields
        };
      }
    }

    for (let sourceType of Object.keys(relations)) {
      if (!this.schema[sourceType]) {
        throw new Error(
          `The ${sourceType} model does not exist so it cannot be declared as a relation on the ${
            modelName
          } model.`
        );
      }
      let fieldRelations = relations[sourceType];
      if (!this._typeRelations[sourceType]) {
        this._typeRelations[sourceType] = {};
      }
      if (!this._typeRelations[sourceType][modelName]) {
        this._typeRelations[sourceType][modelName] = fieldRelations;
      }
    }

    this.modelValidators[modelName] = createModelValidator(
      modelName,
      modelSchema.fields,
      { maxErrorCount: this.maxErrorCount }
    );
  }

  this.options.modelValidators = this.modelValidators;

  let cacheDisabled;
  if (this.options.agServer) {
    this.agServer = this.options.agServer;
    cacheDisabled = this.options.cacheDisabled || false;
  } else {
    this.agServer = null;
    if (this.options.hasOwnProperty('cacheDisabled')) {
      cacheDisabled = this.options.cacheDisabled || false;
    } else {
      // If agServer is not defined and cacheDisabled isn't defined,
      // then by default we will disable the cache.
      cacheDisabled = true;
    }
  }

  this.cache = new Cache({
    cacheDisabled: cacheDisabled,
    cacheDuration: this.options.cacheDuration
  });
  this._resourceChannelCleanupTimeouts = new Map();
  this.options.readResource = (query) => this._readResource(query);

  (async () => {
    for await (let {query} of this.cache.listener('expire')) {
      this._cleanupResourceChannel(query);
    }
  })();
  (async () => {
    for await (let {query} of this.cache.listener('clear')) {
      this._scheduleResourceChannelCleanup(query);
    }
  })();

  if (this.agServer) {
    this.accessFilter = new AccessController(this.agServer, this.options);

    (async () => {
      for await (let event of this.accessFilter.listener('error')) {
        this.emit('error', event);
      }
    })();

    this.publish = this.agServer.exchange.transmitPublish.bind(this.agServer.exchange);

    (async () => {
      let consumer = this.agServer.listener('handshake').createConsumer();
      while (true) {
        let packet = await consumer.next();
        if (packet.value && packet.value.socket) {
          this._attachSocket(packet.value.socket);
        }
      }
    })();
  } else {
    // If no server is available, publish will be a no-op.
    this.publish = () => {};
  }
};

AGCRUDRethink.prototype = Object.create(AsyncStreamEmitter.prototype);

AGCRUDRethink.prototype._wait = function (duration) {
  return new Promise((resolve) => setTimeout(resolve, duration));
};

// Runs an idempotent database operation, retrying it while the database is
// unreachable or not yet ready (e.g. still starting up) if connectRetryDelay is set.
AGCRUDRethink.prototype._retryWhileDisconnected = async function (operation) {
  let attempt = 0;
  while (true) {
    try {
      return await operation();
    } catch (error) {
      if (!this.connectRetryDelay || !isConnectionError(error)) {
        throw error;
      }
      attempt++;
      this.emit('connectionRetry', {error, delay: this.connectRetryDelay, attempt});
      await this._wait(this.connectRetryDelay);
    }
  }
};

// Resolves once the database answers a query, for callers which run their own
// queries at startup.
AGCRUDRethink.prototype.waitForConnection = function () {
  return this._retryWhileDisconnected(() => this.rethink.expr(true).run());
};

AGCRUDRethink.prototype._isAlreadyExistsError = function (error) {
  return !!error && typeof error.message === 'string' && /already exists/i.test(error.message);
};

AGCRUDRethink.prototype._getErrorMessage = function (error) {
  if (!error) return '';
  if (typeof error.msg === 'string') return error.msg;
  if (typeof error.message === 'string') return error.message;
  return '';
};

// These messages are matched against the index name specifically; RethinkDB
// uses the same ReqlOpFailedError type for unrelated failures.
AGCRUDRethink.prototype._isIndexAlreadyExistsError = function (error) {
  return /^Index `[^`]*` already exists/i.test(this._getErrorMessage(error));
};

AGCRUDRethink.prototype._isIndexDoesNotExistError = function (error) {
  return /^Index `[^`]*` does not exist/i.test(this._getErrorMessage(error));
};

// If a concurrent worker created the index first, then the desired state has
// already been reached so the error can be ignored.
AGCRUDRethink.prototype._createIndex = async function (modelName, ...indexArgs) {
  try {
    await this.rethink.table(modelName).indexCreate(...indexArgs).run();
  } catch (error) {
    if (!this._isIndexAlreadyExistsError(error)) {
      throw error;
    }
  }
};

// If a concurrent worker dropped the index first, then the desired state has
// already been reached so the error can be ignored.
AGCRUDRethink.prototype._dropIndex = async function (modelName, indexName) {
  try {
    await this.rethink.table(modelName).indexDrop(indexName).run();
  } catch (error) {
    if (!this._isIndexDoesNotExistError(error)) {
      throw error;
    }
  }
};

// Returns all of the entries of the specified RethinkDB system config table
// (e.g. db_config or table_config) which match the specified filter, grouped
// by their name property.
AGCRUDRethink.prototype._getSchemaEntriesByName = async function (configTableName, filter) {
  let entries = await this.rethink.db('rethinkdb').table(configTableName).filter(filter).run();
  let entriesByName = {};
  for (let entry of entries) {
    if (!entriesByName[entry.name]) {
      entriesByName[entry.name] = [];
    }
    entriesByName[entry.name].push(entry);
  }
  for (let name of Object.keys(entriesByName)) {
    // Sorting by id guarantees that every worker agrees on which entry to keep.
    entriesByName[name].sort((entryA, entryB) => {
      if (entryA.id > entryB.id) return 1;
      if (entryA.id < entryB.id) return -1;
      return 0;
    });
  }
  return entriesByName;
};

// Removes duplicate databases or tables (as can happen when multiple workers
// create the same database or table concurrently). The entry with the smallest
// id is kept and all others are dropped.
AGCRUDRethink.prototype._dropDuplicateSchemaEntries = async function (configTableName, filter, nameSet) {
  let entriesByName = await this._getSchemaEntriesByName(configTableName, filter);
  let duplicates = [];
  for (let name of Object.keys(entriesByName)) {
    if (nameSet && !nameSet.has(name)) continue;
    duplicates = duplicates.concat(entriesByName[name].slice(1));
  }
  for (let duplicate of duplicates) {
    // Deleting a row which another worker has already deleted is not an error;
    // RethinkDB reports it as skipped. Some write failures are reported in the
    // result rather than thrown, so check for them explicitly.
    let result = await this.rethink.db('rethinkdb').table(configTableName).get(duplicate.id).delete().run();
    if (result && result.errors) {
      throw new Error(
        `Failed to drop the duplicate ${configTableName} entry with id ${
          duplicate.id
        } because of error: ${result.first_error}`
      );
    }
  }
  return duplicates;
};

// Creates the database if it does not already exist and then makes sure that
// only a single database with that name remains.
AGCRUDRethink.prototype._createDatabase = async function (dbName) {
  let databases = await this.rethink.dbList().run();
  let created = false;
  if (!databases.includes(dbName)) {
    try {
      await this.rethink.dbCreate(dbName).run();
      created = true;
    } catch (error) {
      if (!this._isAlreadyExistsError(error)) {
        throw error;
      }
      // Another worker created the database at the same time; it may have
      // created a duplicate so the settlement/cleanup below still applies.
      created = true;
    }
  }
  if (created) {
    // Give any concurrent workers enough time to finish creating their own
    // copies of the database before deciding which one to keep.
    await this._wait(this.schemaSettlementDelay);
  }
  let duplicates = await this._dropDuplicateSchemaEntries('db_config', {name: dbName});
  for (let duplicate of duplicates) {
    this.emit('duplicateSchemaEntry', {type: 'database', name: dbName, id: duplicate.id});
  }
};

// Creates any of the specified tables which do not already exist and then makes
// sure that only a single table with each name remains within the database.
AGCRUDRethink.prototype._createTables = async function (dbName, tableNames) {
  let existingTables = await this.rethink.db(dbName).tableList().run();
  let existingTablesSet = new Set(existingTables);
  let missingTableNames = tableNames.filter((tableName) => !existingTablesSet.has(tableName));
  await Promise.all(
    missingTableNames.map(async (tableName) => {
      try {
        await this.rethink.db(dbName).tableCreate(tableName).run();
      } catch (error) {
        if (!this._isAlreadyExistsError(error)) {
          throw error;
        }
      }
    })
  );
  // Whether this worker created the tables or lost the race to another worker,
  // duplicates may exist so the settlement/cleanup below applies either way.
  if (missingTableNames.length) {
    // Give any concurrent workers enough time to finish creating their own
    // copies of the tables before deciding which ones to keep.
    await this._wait(this.schemaSettlementDelay);
  }
  let duplicates = await this._dropDuplicateSchemaEntries(
    'table_config',
    (table) => table('db').eq(dbName),
    new Set(tableNames)
  );
  for (let duplicate of duplicates) {
    this.emit('duplicateSchemaEntry', {type: 'table', name: duplicate.name, id: duplicate.id});
  }
};

AGCRUDRethink.prototype.init = function () {
  return this._retryWhileDisconnected(() => this._init());
};

// Every step only creates what is missing, so it is safe to run again after a failure.
AGCRUDRethink.prototype._init = async function () {
  let dbName = this.options.databaseOptions.db;
  await this._createDatabase(dbName);
  await this._createTables(dbName, Object.keys(this.schema));
  // Each model only touches its own table, so they can be set up in parallel.
  await Promise.all(Object.keys(this.schema).map(async (modelName) => {
    let modelSchema = this.schema[modelName];
    let indexes = modelSchema.indexes || [];
    let activeIndexesSet = new Set(
      await this.rethink.table(modelName).indexList().run()
    );
    let indexesToBuild = modelSchema.indexesToBuild || [];
    let indexesToRebuild = [];
    for (let indexName of indexesToBuild) {
      if (activeIndexesSet.has(indexName)) {
        indexesToRebuild.push(indexName);
      }
    }
    await Promise.all(
      indexesToRebuild.map(async (indexName) => {
        await this._dropIndex(modelName, indexName);
      })
    );
    let indexesToBuildSet = new Set(indexesToBuild);
    await Promise.all(
      indexes.map(async (indexData) => {
        if (typeof indexData === 'string') {
          if (!activeIndexesSet.has(indexData) || indexesToBuildSet.has(indexData)) {
            await this._createIndex(modelName, indexData);
          }
        } else {
          if (!indexData.name) {
            throw new Error(
              `One of the indexes for the ${
                modelName
              } model schema was invalid. Each index must either be a string or an object with a name property. If it is an object, it may also specify optional fn and options properties.`
            );
          }
          if (!activeIndexesSet.has(indexData.name) || indexesToBuildSet.has(indexData.name)) {
            if (indexData.type === 'compound') {
              await this._createIndex(modelName, indexData.name, indexData.fn(this.rethink));
            } else {
              await this._createIndex(modelName, indexData.name, indexData.fn, indexData.options);
            }
          }
        }
      })
    );
  }));
};

AGCRUDRethink.prototype._getResourceChannelName = function (resource) {
  return this.channelPrefix + resource.type + '/' + resource.id;
};

AGCRUDRethink.prototype._getResourcePropertyChannelName = function (resourceProperty) {
  return this.channelPrefix + resourceProperty.type + '/' + resourceProperty.id + '/' + resourceProperty.field;
};

// Keeps the subscription for a while after a resource has changed, as it is likely to be read
// again. Subscribing again takes time to reach the other hosts, and a change which they make in
// the meantime would be missed.
AGCRUDRethink.prototype._scheduleResourceChannelCleanup = function (resource) {
  if (!this.agServer) return;
  let resourceChannelName = this._getResourceChannelName(resource);
  clearTimeout(this._resourceChannelCleanupTimeouts.get(resourceChannelName));
  this._resourceChannelCleanupTimeouts.set(
    resourceChannelName,
    setTimeout(() => this._cleanupResourceChannel(resource), this.cache.cacheDuration)
  );
};

AGCRUDRethink.prototype._cleanupResourceChannel = function (resource) {
  if (!this.agServer) return;
  let resourceChannelName = this._getResourceChannelName(resource);
  clearTimeout(this._resourceChannelCleanupTimeouts.get(resourceChannelName));
  this._resourceChannelCleanupTimeouts.delete(resourceChannelName);
  // A newer cache entry still needs the subscription.
  if (this.cache.get(resource)) return;
  let resourceChannel = this.agServer.exchange.channel(resourceChannelName);
  resourceChannel.unsubscribe();
  resourceChannel.kill();
};

AGCRUDRethink.prototype._handleResourceChange = function (resource) {
  this.cache.clear(resource);
};

AGCRUDRethink.prototype._mapResourceField = function (fieldName, resource, sourceType, targetType) {
  if (
    this._typeRelations[sourceType] &&
    this._typeRelations[sourceType][targetType] &&
    this._typeRelations[sourceType][targetType][fieldName]
  ) {
    let relationFn = this._typeRelations[sourceType][targetType][fieldName];
    return {
      success: true,
      value: relationFn(resource)
    };
  }
  return {
    success: false
  };
};

AGCRUDRethink.prototype._getForeignViews = function (type) {
  return getOwnProperty(this._foreignViews, type) || {};
};

AGCRUDRethink.prototype._getViews = function (type) {
  let typeSchema = getOwnProperty(this.schema, type) || {};
  return typeSchema.views || {};
};

AGCRUDRethink.prototype._isValidView = function (type, viewName) {
  let modelViews = this._getViews(type);
  return modelViews.hasOwnProperty(viewName);
};

AGCRUDRethink.prototype._getView = function (type, viewName) {
  let modelViews = this._getViews(type);
  return getOwnProperty(modelViews, viewName);
};

AGCRUDRethink.prototype._getViewChannelName = function (viewName, viewParams, type) {
  let primaryParams;
  let viewSchema = this._getView(type, viewName);

  if (viewSchema && viewSchema.primaryFields) {
    primaryParams = {};

    for (let field of viewSchema.primaryFields) {
      primaryParams[field] = viewParams[field] === undefined ? null : viewParams[field];
    }
  } else {
    primaryParams = viewParams || {};
  }
  if (!this.options.typedViewChannelParams) {
    for (let [key, value] of Object.entries(primaryParams)) {
      primaryParams[key] = String(value);
    }
  }
  let viewPrimaryParamsString = jsonStableStringify(primaryParams);
  return this.channelPrefix + viewName + '(' + viewPrimaryParamsString + '):' + type;
};

AGCRUDRethink.prototype._areObjectsEqual = function (objectA, objectB) {
  let objectStringA = jsonStableStringify(objectA || {});
  let objectStringB = jsonStableStringify(objectB || {});
  return objectStringA === objectStringB;
};

AGCRUDRethink.prototype._isModelFieldMulti = function (type, field) {
  let fieldSchema = getOwnProperty(getOwnProperty(this.schema, type)?.fields, field);
  return fieldSchema?.options?.multi || false;
};

AGCRUDRethink.prototype._publishToViewChannel = function (viewData, operation, otherViewData) {
  let viewSchema = this._getView(viewData.type, viewData.view);
  if (!viewSchema || viewSchema.disableRealtime) return;
  let paramsVariants = [];
  let params = viewData.params;
  
  let otherParams = otherViewData?.params || {};
  let otherMultiParams = {};
  for (let [field, value] of Object.entries(otherParams)) {
    if (typeof value !== 'string') continue;
    if (this._isModelFieldMulti(viewData.type, field)) {
      otherMultiParams[field] = Object.fromEntries(
        value.split(',').map(
          (value, i) => [i, {[value.trim()]: true}]
        )
      );
    }
  }
  if (params) {
    paramsVariants.push(params);
  } else {
    params = {};
  }
  for (let [field, value] of Object.entries(params)) {
    if (value == null) {
      let paramsClone = {...params};
      paramsClone[field] = 'false';
      paramsVariants.push(paramsClone);
    }
    if (typeof value !== 'string') continue;
    if (this._isModelFieldMulti(viewData.type, field)) {
      let multiParts = value.split(',');
      if (multiParts.length > 1) {
        let i = 0;
        for (let part of multiParts) {
          let paramsClone = {...params};
          let value = part.trim();
          if (!otherMultiParams[field]?.[i]?.[value]) {
            paramsClone[field] = value;
            paramsVariants.push(paramsClone);
          }
          i++;
        }
      }
    }
  }
  for (let i = 0; i < paramsVariants.length; i++) {
    if (i > this.maxMultiPublish) break;
    let viewParams = paramsVariants[i];
    let viewChannelName = this._getViewChannelName(viewData.view, viewParams, viewData.type);
    if (operation === undefined) {
      this.publish(viewChannelName);
    } else {
      this.publish(viewChannelName, operation);
    }
  }
};

AGCRUDRethink.prototype._publishViewUpdates = async function (query, newResource, oldResource) {
  let oldAffectedViewData = this.getQueryAffectedViews(query, oldResource);

  let oldViewDataMap = {};
  for (let viewData of oldAffectedViewData) {
    oldViewDataMap[`${viewData.view}:${viewData.type}`] = viewData;
  }

  let newAffectedViewData = this.getQueryAffectedViews(query, newResource);

  for (let viewData of newAffectedViewData) {
    let oldViewData = oldViewDataMap[`${viewData.view}:${viewData.type}`] || {};
    let areViewParamsEqual = this._areObjectsEqual(oldViewData.params, viewData.params);

    if (areViewParamsEqual) {
      let areAffectingDataEqual = this._areObjectsEqual(oldViewData.affectingData, viewData.affectingData);

      if (!areAffectingDataEqual) {
        this._publishToViewChannel(viewData, {
          type: 'update',
          value: {
            id: query.id
          }
        });
      }
    } else {
      this._publishToViewChannel(oldViewData, {
        type: 'update',
        value: {
          id: query.id
        }
      }, viewData);
      this._publishToViewChannel(viewData, {
        type: 'update',
        value: {
          id: query.id
        }
      }, oldViewData);
    }
  }
};

AGCRUDRethink.prototype.getModifiedResourceFields = function (updateDetails) {
  let oldResource = updateDetails.oldResource || {};
  let newResource = updateDetails.newResource || {};
  let modifiedFieldsMap = {};

  for (let fieldName of Object.keys(oldResource)) {
    if (oldResource[fieldName] !== newResource[fieldName]) {
      modifiedFieldsMap[fieldName] = {before: oldResource[fieldName], after: newResource[fieldName]};
    }
  }
  for (let fieldName of Object.keys(newResource)) {
    if (!modifiedFieldsMap.hasOwnProperty(fieldName) && newResource[fieldName] !== oldResource[fieldName]) {
      modifiedFieldsMap[fieldName] = {before: oldResource[fieldName], after: newResource[fieldName]};
    }
  }

  return modifiedFieldsMap;
};

AGCRUDRethink.prototype.getQueryAffectedViews = function (query, resource) {
  let updateDetails = {
    type: query.type,
    resource
  };
  if (query.field) {
    updateDetails.fields = [query.field];
  }
  return this.getAffectedViews(updateDetails);
};

AGCRUDRethink.prototype.getAffectedViews = function (updateDetails) {
  let affectedViews = [];
  let resource = updateDetails.resource || {};

  let viewSchemaMap = this._getViews(updateDetails.type);
  let foreignViewsMap = this._getForeignViews(updateDetails.type);

  let allViewSchemas = Object.keys(viewSchemaMap)
  .map((viewName) => {
    return {
      name: viewName,
      type: updateDetails.type,
      schema: viewSchemaMap[viewName]
    };
  })
  .concat(
    Object.keys(foreignViewsMap).flatMap((parentType) => {
      let viewSchemaMap = foreignViewsMap[parentType];
      return Object.keys(viewSchemaMap).map((viewName) => {
        let viewSchema = viewSchemaMap[viewName];
        return {
          name: viewName,
          type: parentType,
          schema: viewSchema
        };
      });
    })
  );

  for (let viewData of allViewSchemas) {
    let viewName = viewData.name;
    let viewSchema = viewData.schema;
    let paramFields = viewSchema.paramFields || [];
    let affectingFields = viewSchema.affectingFields || [];

    let params = {};
    let affectingData = {};

    for (let fieldName of paramFields) {
      let {success, value} = this._mapResourceField(fieldName, resource, updateDetails.type, viewData.type);
      if (success) {
        params[fieldName] = value;
        affectingData[fieldName] = value;
      } else {
        params[fieldName] = resource[fieldName];
        affectingData[fieldName] = resource[fieldName];
      }
    }

    for (let fieldName of affectingFields) {
      let {success, value} = this._mapResourceField(fieldName, resource, updateDetails.type, viewData.type);
      if (success) {
        affectingData[fieldName] = value;
      } else {
        affectingData[fieldName] = resource[fieldName];
      }
    }

    if (updateDetails.fields) {
      let updatedFields = updateDetails.fields;
      let isViewAffectedByUpdate = false;

      let affectingFieldsLookup = {
        id: true
      };
      for (let fieldName of paramFields) {
        affectingFieldsLookup[fieldName] = true;
      }
      for (let fieldName of affectingFields) {
        affectingFieldsLookup[fieldName] = true;
      }

      let modifiedFieldsLength = updatedFields.length;
      for (let i = 0; i < modifiedFieldsLength; i++) {
        let fieldName = updatedFields[i];
        if (affectingFieldsLookup[fieldName]) {
          isViewAffectedByUpdate = true;
          break;
        }
      }

      if (isViewAffectedByUpdate) {
        affectedViews.push({
          view: viewName,
          type: viewData.type,
          params,
          affectingData
        });
      }
    } else {
      affectedViews.push({
        view: viewName,
        type: viewData.type,
        params,
        affectingData
      });
    }
  }
  return affectedViews;
};

AGCRUDRethink.prototype._updateDb = async function (type, id, record) {
  let result = await this.rethink.table(type).get(id).update(record, {returnChanges: true}).run();
  if (result.errors) {
    throw errors.create(result.first_error);
  }
  if (!result.changes.length) {
    return {};
  }
  return result.changes[0].new_val;
};

/*
  If you update the database outside of ag-crud-rethink, you can use this method
  to clear ag-crud-rethink cache for a resource and notify all client subscribers
  about the change.

  The updateDetails argument must be an object with the following properties:
    type: The resource type which was updated (name of the collection).
    id: The id of the specific resource/document which was updated.
    fields: Fields which were updated within the resource - Can be either
      an array of field names or an object where each key represents a field name
      and each value represents the new updated value for the field (providing
      updated values is a performance optimization).
*/
AGCRUDRethink.prototype.notifyResourceUpdate = function (updateDetails) {
  if (updateDetails == null) {
    let invalidArgumentsError = new Error('The updateDetails object was not specified');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  if (updateDetails.type === undefined) {
    let invalidArgumentsError = new Error('The updateDetails object did not have a type property');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  if (updateDetails.id === undefined) {
    let invalidArgumentsError = new Error('The updateDetails object did not have an id property');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  if (updateDetails.fields === undefined) {
    let invalidArgumentsError = new Error('The updateDetails object did not have a fields property');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }

  let resourceChannelName = this._getResourceChannelName(updateDetails);
  // This will cause the resource cache to clear itself.
  this.publish(resourceChannelName);

  let updatedFields = updateDetails.fields || [];
  if (Array.isArray(updatedFields)) {
    for (let fieldName of updatedFields) {
      let resourcePropertyChannelName = this._getResourcePropertyChannelName({
        type: updateDetails.type,
        id: updateDetails.id,
        field: fieldName
      });
      // Notify individual field subscribers about the change.
      this.publish(resourcePropertyChannelName);
    }
  } else {
    // Notify individual field subscribers about the change and provide the new value.
    for (let fieldName of Object.keys(updatedFields)) {
      let resourcePropertyChannelName = this._getResourcePropertyChannelName({
        type: updateDetails.type,
        id: updateDetails.id,
        field: fieldName
      });
      let fieldValue = updatedFields[fieldName];
      if (typeof fieldValue === 'function') {
        // Do not publish raw RethinkDB predicates or functions.
        this.publish(resourcePropertyChannelName);
      } else {
        this.publish(resourcePropertyChannelName, {
          type: 'update',
          value: fieldValue
        });
      }
    }
  }
};

/*
  If you update the database outside of ag-crud-rethink, you can use this method
  to clear ag-crud-rethink cache for a view and notify all client subscribers
  about the change.

  The updateDetails argument must be an object with the following properties:
    type: The resource type which was updated (name of the collection).
    view: The name of the view.
    params: The predicate object/value which defines the affected view.
*/
AGCRUDRethink.prototype.notifyViewUpdate = function (updateDetails, operation) {
  if (updateDetails == null) {
    let invalidArgumentsError = new Error('The updateDetails object was not specified');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  if (updateDetails.type === undefined) {
    let invalidArgumentsError = new Error('The updateDetails object did not have a type property');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  if (updateDetails.view === undefined) {
    let invalidArgumentsError = new Error('The updateDetails object did not have a view property');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  if (updateDetails.params === undefined) {
    let invalidArgumentsError = new Error('The updateDetails object did not have a params property');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  this._publishToViewChannel(updateDetails, operation);
};

/*
  If you update the database outside of ag-crud-rethink, you can use this method
  to clear ag-crud-rethink cache and notify all client subscribers (both the resource
  and any affected views) about the change.

  The updateDetails argument must be an object with the following properties:
    type: The resource type which was updated (name of the collection).
    oldResource: The old document/resource before the update was made.
      If the resource did not exist before (newly created), then this
      should be set to null.
    newResource: The new document/resource after the update was made.
      If the resource no longer exists after the operation (deleted), then
      this should be set to null.
*/
AGCRUDRethink.prototype.notifyUpdate = function (updateDetails) {
  if (updateDetails == null) {
    let invalidArgumentsError = new Error('The updateDetails object was not specified');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  if (updateDetails.type === undefined) {
    let invalidArgumentsError = new Error('The updateDetails object did not have a type property');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }
  if (updateDetails.oldResource === undefined && updateDetails.newResource === undefined) {
    let invalidArgumentsError = new Error('The updateDetails object did not have either an oldResource or newResource property');
    invalidArgumentsError.name = 'InvalidArgumentsError';
    throw invalidArgumentsError;
  }

  let refResource = updateDetails.oldResource || updateDetails.newResource || {};
  let oldResource = updateDetails.oldResource || {};
  let newResource = updateDetails.newResource || {};

  let updatedFieldsMap = this.getModifiedResourceFields(updateDetails);
  let updatedFieldsList = Object.keys(updatedFieldsMap);

  if (!updatedFieldsList.length) {
    return;
  }

  this.notifyResourceUpdate({
    type: updateDetails.type,
    id: refResource.id,
    fields: updatedFieldsList
  });

  let oldViewParamsMap = {};
  let oldResourceAffectedViews = this.getAffectedViews({
    type: updateDetails.type,
    resource: oldResource,
    fields: updatedFieldsList
  });

  let newResourceAffectedViews = this.getAffectedViews({
    type: updateDetails.type,
    resource: newResource,
    fields: updatedFieldsList
  });

  for (let viewData of oldResourceAffectedViews) {
    oldViewParamsMap[viewData.view] = viewData.params;
  }

  for (let viewData of oldResourceAffectedViews) {
    let operation;
    if (updateDetails.newResource == null) {
      operation = {
        type: 'delete',
        value: {
          id: refResource.id
        }
      };
    } else {
      operation = {
        type: 'update',
        value: {
          id: refResource.id
        }
      };
    }
    this.notifyViewUpdate({
      type: viewData.type,
      view: viewData.view,
      params: viewData.params
    }, operation);
  }

  for (let viewData of newResourceAffectedViews) {
    if (!this._areObjectsEqual(oldViewParamsMap[viewData.view], viewData.params)) {
      let operation;
      if (updateDetails.oldResource == null) {
        operation = {
          type: 'create',
          value: {
            id: refResource.id
          }
        };
      } else {
        operation = {
          type: 'update',
          value: {
            id: refResource.id
          }
        };
      }
      this.notifyViewUpdate({
        type: viewData.type,
        view: viewData.view,
        params: viewData.params
      }, operation);
    }
  }
};

// Add a new document to a collection. This will send a change notification to each
// affected view (taking into account the affected page number within each view).
// This allows views to update themselves on the front-end in real-time.
AGCRUDRethink.prototype.create = async function (query, socket) {
  this._validateQuery({action: 'create', ...query});
  return this._create(query, socket);
};

AGCRUDRethink.prototype._create = async function (query, socket) {
  let modelValidator = getOwnProperty(this.modelValidators, query.type);

  try {
    if (modelValidator == null) {
      let error = new Error(`The ${query.type} model type is not supported - It is not part of the schema`);
      error.name = 'CRUDInvalidModelType';
      throw error;
    }
    if (!query.value || typeof query.value !== 'object') {
      let error = new Error('Cannot create a document from a primitive - Must be an object');
      error.name = 'CRUDInvalidParams';
      throw error;
    }
    query.value = modelValidator(query.value);

    let result = await this.rethink.table(query.type)
      .insert(query.value, {returnChanges: true})
      .run();
    if (result.errors) {
      throw errors.create(result.first_error);
    }
    result = result.changes[0].new_val;
    let resourceChannelName = this._getResourceChannelName({
      type: query.type,
      id: result.id
    });
    this.publish(resourceChannelName);

    let affectedViewData = this.getQueryAffectedViews(query, result);
    for (let viewData of affectedViewData) {
      this._publishToViewChannel(viewData, {
        type: 'create',
        value: {
          id: result.id
        }
      });
    }
    this.emit('create', {query, result});

    return result.id;

  } catch (error) {
    this.emit('error', {error});
    this.emit('createFail', {query, error});
    throw error;
  }
};

// Read either a collection of IDs, a single document or a single field
// within a document. To achieve efficient field-level granularity, a cache is used.
// A cache entry will automatically get cleared when ag-crud-rethink detects
// a real-time change to a field which is cached.
AGCRUDRethink.prototype.read = async function (query, socket) {
  this._validateQuery({action: 'read', ...query});
  return this._read(query, socket);
};

// Reads a document through the cache. Anything which caches a document must go through here, so
// that the cache entry is cleared when the document changes.
AGCRUDRethink.prototype._readResource = async function (query) {
  // The resource channel subscription only exists to invalidate the cache entry.
  // It is cleaned up once the resource is no longer being read, so it must not be
  // created when the cache is disabled; otherwise every distinct id would leave a
  // subscription behind.
  let shouldWatchResource = !this.cache.cacheDisabled && !!this.agServer;
  let resourceChannelName = this._getResourceChannelName(query);
  let isSubscribedToResourceChannel = !shouldWatchResource ||
    this.agServer.exchange.isSubscribed(resourceChannelName, true);

  if (!isSubscribedToResourceChannel) {
    let resourceChannel = this.agServer.exchange.subscribe(resourceChannelName);
    (async () => {
      for await (let resourceData of resourceChannel) {
        this._handleResourceChange(query);
      }
    })();
  }

  return this.cache.pass(query, async () => {
    return await this.rethink.table(query.type).get(query.id).run();
  });
};

AGCRUDRethink.prototype._read = async function (query, socket) {
  let pageSize = query.pageSize ?? this.options.defaultPageSize;
  let modelValidator = getOwnProperty(this.modelValidators, query.type);
  if (modelValidator == null) {
    let error = new Error(`The ${query.type} model type is not supported - It is not part of the schema`);
    error.name = 'CRUDInvalidModelType';
    throw error;
  }

  let data;
  let count;

  if (query.id) {
    data = await this._readResource(query);
  } else {
    let rethinkQuery = constructTransformedRethinkQuery(this.options, this.rethink.table(query.type), query.type, query.view, query.viewParams);

    let tasks = [];

    if (query.offset) {
      tasks.push(
        rethinkQuery.slice(query.offset, query.offset + pageSize + 1).pluck('id').run()
      );
    } else {
      tasks.push(
        rethinkQuery.limit(pageSize + 1).pluck('id').run()
      );
    }
    if (query.getCount) {
      tasks.push(
        rethinkQuery.count().run()
      );
    }

    let results = await Promise.all(tasks);
    data = results[0];
    count = results[1];
  }

  // If socket does not exist, then the CRUD operation comes from the server-side
  // and we don't need to pass it through an accessFilter.
  let applyPostAccessFilter;
  if (socket && this.accessFilter) {
    applyPostAccessFilter = this.accessFilter.applyPostAccessFilter.bind(this.accessFilter);
  } else {
    applyPostAccessFilter = () => Promise.resolve();
  }
  let accessFilterRequest = {
    r: this.rethink,
    socket,
    action: 'read',
    authToken: socket && socket.authToken,
    query,
    resource: data
  };

  await applyPostAccessFilter(accessFilterRequest);

  // Must run before the field is picked so that hidden fields can't be read individually.
  if (query.id && socket && this.accessFilter) {
    data = await this.accessFilter.applyReadTransform(accessFilterRequest);
  }

  let result;
  if (query.id) {
    if (query.field) {
      if (data == null) {
        data = {};
      }
      result = data[query.field];
      if (typeof result === 'string' && query.sliceTo != null) {
        result = result.slice(0, query.sliceTo);
      }
    } else {
      result = data;
    }
  } else {
    let documentList = [];
    let resultCount = Math.min(data.length, pageSize);

    for (let i = 0; i < resultCount; i++) {
      documentList.push(data[i].id || null);
    }
    result = {
      data: documentList
    };

    if (query.getCount) {
      result.count = count;
    }

    if (data.length < pageSize + 1) {
      result.isLastPage = true;
    }
  }

  this.emit('read', {query, result});

  // Return null instead of undefined - That way the frontend will know
  // that the value was read but didn't exist (or was null).
  if (result === undefined) {
    return null;
  }

  return result;
};

// Update a single whole document or one or more fields within a document.
// Whenever a document is updated, it may affect the ordering and pagination of
// certain views. This update operation will send notifications to all affected
// clients to let them know if a view that they are currently looking at
// has been affected by the update operation - This allows them to update
// themselves in real-time.
AGCRUDRethink.prototype.update = async function (query, socket) {
  this._validateQuery({action: 'update', ...query});
  return this._update(query, socket);
};

AGCRUDRethink.prototype._update = async function (query, socket) {
  let modelValidator = getOwnProperty(this.modelValidators, query.type);

  try {
    if (modelValidator == null) {
      let error = new Error(`The ${query.type} model type is not supported - It is not part of the schema`);
      error.name = 'CRUDInvalidModelType';
      throw error;
    }
    if (query.id == null) {
      let error = new Error('Cannot update document without specifying an id');
      error.name = 'CRUDInvalidParams';
      throw error;
    }

    // If socket does not exist, then the CRUD operation comes from the server-side
    // and we don't need to pass it through a accessFilter.
    let applyPostAccessFilter;
    if (socket && this.accessFilter) {
      applyPostAccessFilter = this.accessFilter.applyPostAccessFilter.bind(this.accessFilter);
    } else {
      applyPostAccessFilter = () => Promise.resolve();
    }

    let modelInstance;

    if (query.field) {
      if (query.field === 'id') {
        let error = new Error('Cannot modify the id field of an existing document');
        error.name = 'CRUDInvalidOperation';
        throw error;
      }
      modelInstance = await this.rethink.table(query.type).get(query.id).run();
    } else {
      if (!query.value || typeof query.value !== 'object') {
        let error = new Error('Cannot replace document with a primitive - Must be an object');
        error.name = 'CRUDInvalidOperation';
        throw error;
      }
      modelInstance = await this.rethink.table(query.type).get(query.id).run();
    }

    let modelInstanceClone = {...modelInstance};

    let accessFilterRequest = {
      r: this.rethink,
      socket,
      action: 'update',
      authToken: socket && socket.authToken,
      query,
      resource: modelInstance
    };

    await applyPostAccessFilter(accessFilterRequest);

    let queryValue;

    if (query.field) {
      queryValue = modelValidator({[query.field]: query.value}, true, true);
    } else {
      queryValue = modelValidator(query.value, true, true);
    }

    let result = await this._updateDb(query.type, query.id, queryValue);
    // Update the cache with the sanitized value. For a field update, queryValue is
    // already shaped as {[query.field]: value} so nested objects stay under their field.
    // RethinkDB expressions (e.g. r.now()) are functions whose result is only known to
    // the database, so in that case the cache entry is cleared instead of patched.
    let hasComputedValue = Object.values(queryValue || {}).some(
      (value) => typeof value === 'function'
    );
    if (hasComputedValue) {
      this.cache.clear(query);
    } else {
      this.cache.update({
        type: query.type,
        id: query.id,
        value: queryValue
      });
    }

    let resourceChannelName = this._getResourceChannelName(query);
    this.publish(resourceChannelName);

    let publisherId = typeof query.publisherId === 'string' ? query.publisherId : undefined;

    if (query.field) {
      // The validator returns {[query.field]: value}; field subscribers expect the bare value.
      let fieldValue = queryValue[query.field];
      if (fieldValue === undefined) {
        fieldValue = null;
      }
      if (typeof fieldValue === 'function') {
        // Do not publish raw RethinkDB predicates or functions.
        this.publish(this.channelPrefix + query.type + '/' + query.id + '/' + query.field);
      } else {
        this.publish(this.channelPrefix + query.type + '/' + query.id + '/' + query.field, {
          type: 'update',
          value: fieldValue,
          publisherSocketId: socket && socket.id,
          publisherId
        });
      }
    } else {
      queryValue = queryValue || {};
      for (let field of Object.keys(queryValue)) {
        let value = queryValue[field];
        if (value === undefined) {
          value = null;
        }
        if (typeof value === 'function') {
          // Do not publish raw RethinkDB predicates or functions.
          this.publish(this.channelPrefix + query.type + '/' + query.id + '/' + field);
        } else {
          this.publish(this.channelPrefix + query.type + '/' + query.id + '/' + field, {
            type: 'update',
            value,
            publisherSocketId: socket && socket.id,
            publisherId
          });
        }
      }
    }
    this._publishViewUpdates(query, result, modelInstanceClone);
    this.emit('update', {query, result, original: modelInstanceClone});

  } catch (error) {
    this.emit('error', {error});
    this.emit('updateFail', {query, error});
    throw error;
  }
};

// Delete a single document or field from a document.
// This will notify affected views so that they may update themselves
// in real-time.
AGCRUDRethink.prototype.delete = async function (query, socket) {
  this._validateQuery({action: 'delete', ...query});
  return this._delete(query, socket);
};

AGCRUDRethink.prototype._delete = async function (query, socket) {
  let modelValidator = getOwnProperty(this.modelValidators, query.type);

  try {
    if (modelValidator == null) {
      let error = new Error(`The ${query.type} model type is not supported - It is not part of the schema`);
      error.name = 'CRUDInvalidModelType';
      throw error;
    }
  } catch (error) {
    this.emit('error', {error});
    this.emit('deleteFail', {query, error});
    throw error;
  }

  if (!query.id) {
    let error = new Error('Cannot delete an entire collection - ID must be provided');
    error.name = 'CRUDInvalidParams';
    throw error;
  }

  // If socket does not exist, then the CRUD operation comes from the server-side
  // and we don't need to pass it through a accessFilter.
  let applyPostAccessFilter;
  if (socket && this.accessFilter) {
    applyPostAccessFilter = this.accessFilter.applyPostAccessFilter.bind(this.accessFilter);
  } else {
    applyPostAccessFilter = () => Promise.resolve();
  }

  let modelInstance = await this.rethink.table(query.type).get(query.id).run();
  let modelInstanceClone = {...modelInstance};

  let accessFilterRequest = {
    r: this.rethink,
    socket,
    action: 'delete',
    authToken: socket && socket.authToken,
    query,
    resource: modelInstance
  };

  await applyPostAccessFilter(accessFilterRequest);

  let original;
  let result;
  if (query.field) {
    modelValidator({[query.field]: undefined}, true, true);
    result = await this.rethink.table(query.type).get(query.id)
      .replace(
        (row) => {
          return row.without(query.field);
        },
        {returnChanges: true}
      )
      .run();
    if (result.errors) {
      throw errors.create(result.first_error);
    }
    original = result.changes.length ? result.changes[0].old_val : {};
    result = result.changes.length ? result.changes[0].new_val : {};
  } else {
    result = await this.rethink.table(query.type)
      .get(query.id).delete({returnChanges: true}).run();
    if (result.errors) {
      throw errors.create(result.first_error);
    }
    original = result.changes.length ? result.changes[0].old_val : {};
    result = result.changes.length ? result.changes[0].new_val : {};
  }

  let resourceChannelName = this._getResourceChannelName(query);
  this.publish(resourceChannelName);

  let publisherId = typeof query.publisherId === 'string' ? query.publisherId : undefined;

  if (query.field) {
    this._publishViewUpdates(query, result, modelInstanceClone);
    this.publish(this.channelPrefix + query.type + '/' + query.id + '/' + query.field, {
      type: 'delete',
      publisherSocketId: socket && socket.id,
      publisherId
    });
  } else {
    let oldAffectedViewData = this.getQueryAffectedViews(query, modelInstanceClone);
    for (let viewData of oldAffectedViewData) {
      this._publishToViewChannel(viewData, {
        type: 'delete',
        value: {
          id: query.id
        }
      });
    }

    let modelSchema = getOwnProperty(this.schema, query.type);
    let deletedFields = Object.keys(modelSchema?.fields || {});

    for (let field of deletedFields) {
      this.publish(this.channelPrefix + query.type + '/' + query.id + '/' + field, {
        type: 'delete',
        publisherSocketId: socket && socket.id,
        publisherId
      });
    }
  }
  this.emit('delete', {query, result, original});
};

AGCRUDRethink.prototype._attachSocket = function (socket) {
  let actionHandlers = {
    create: async (query) => {
      return this._create(query, socket);
    },
    read: async (query) => {
      return this._read(query, socket);
    },
    update: async (query) => {
      return this._update(query, socket);
    },
    delete: async (query) => {
      return this._delete(query, socket);
    }
  };

  // The combined stream ensures that different events are fully processed
  // in the same order as they arrive.
  (async () => {
    for await (let request of socket.procedure('crud')) {
      let {action, ...query} = request?.data || {};
      let result;
      try {
        let actionHandler = getOwnProperty(actionHandlers, action);
        if (!actionHandler) {
          let error = new Error(`Invalid CRUD action ${action}`);
          error.name = 'CRUDInvalidOperation';
          throw error;
        }
        result = await actionHandler(query);
      } catch (error) {
        request.error(
          this.clientErrorMapper(error, action, query)
        );
        continue;
      }
      request.end(result);
    }
  })();
};

AGCRUDRethink.prototype._validateQuery = function (query) {
  validateQuery(query, this.schema);
};

module.exports.AGCRUDRethink = AGCRUDRethink;

module.exports.type = typeBuilder;

module.exports.createModelValidator = createModelValidator;

module.exports.isConnectionError = isConnectionError;

module.exports.attach = function (agServer, options) {
  if (options) {
    options.agServer = agServer;
  } else {
    options = {agServer};
  }
  return new AGCRUDRethink(options);
};
