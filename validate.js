const PUBLISHER_ID_MIN_LENGTH = 1;
const PUBLISHER_ID_MAX_LENGTH = 50;

// Looks up a key on a plain lookup object (schema, views, fields...) without
// falling through to Object.prototype (e.g. 'constructor', '__proto__', 'toString').
function getOwnProperty(object, key) {
  if (object == null || typeof key !== 'string' || !Object.hasOwn(object, key)) {
    return undefined;
  }
  return object[key];
}

function validateQuery(query, schema) {
  if (query == null) {
    throw new Error('Invalid query - The query was null or undefined');
  }
  let queryType = typeof query;
  if (queryType !== 'object') {
    throw new Error(`Invalid query - The query must be an object instead of ${queryType}`);
  }
  if (
    query.action !== 'create' &&
    query.action !== 'read' &&
    query.action !== 'update' &&
    query.action !== 'delete' &&
    query.action !== 'subscribe'
  ) {
    // Subscribe is not mentioned because it is added on the back end and is not a client-side concern.
    throw new Error('Invalid query - The query action must be either create, read, update or delete');
  }
  if (typeof query.type !== 'string') {
    throw new Error('Invalid query - The query type must be a string');
  }
  if (!getOwnProperty(schema, query.type)) {
    throw new Error(`Invalid query - The query type ${query.type} was not defined on the schema`);
  }
  if (query.publisherId != null) {
    if (
      typeof query.publisherId !== 'string' ||
      query.publisherId.length > PUBLISHER_ID_MAX_LENGTH ||
      query.publisherId.length < PUBLISHER_ID_MIN_LENGTH
    ) {
      throw new Error(
        `Invalid query - The optional publisherId property must be a string between ${
          PUBLISHER_ID_MIN_LENGTH
        } and ${
          PUBLISHER_ID_MAX_LENGTH
        } characters in length`
      );
    }
  }

  // Only null and undefined count as not set. Other falsy values (e.g. an empty string) must
  // be rejected; otherwise a field query could be mistaken for a whole document query.
  let fieldIsSet = query.field != null;
  let idIsSet = query.id != null;
  let viewIsSet = query.view != null;

  if (query.action === 'create') {
    // A create always inserts the whole value under the id inside that value, so a separate
    // field or id would be misleading to access filters.
    if (fieldIsSet) {
      throw new Error('Invalid field query - The field property cannot be used with the create action');
    }
    if (idIsSet) {
      throw new Error('Invalid query - The id property cannot be used with the create action; it can be specified inside the value instead');
    }
  }
  if (fieldIsSet) {
    let fieldType = typeof query.field;
    if (fieldType !== 'string') {
      throw new Error(`Invalid field query - The field property must be a string instead of ${fieldType}`);
    }
    if (query.field === '') {
      throw new Error('Invalid field query - The field property cannot be an empty string');
    }
    if (!idIsSet) {
      throw new Error('Invalid field query - The query must have an id property');
    }
  } else if (
    (query.action === 'create' || query.action === 'update') &&
    (typeof query.value !== 'object' || query.value == null)
  ) {
    throw new Error('Invalid query - The query value must be an object if the field is not set');
  }
  if (idIsSet) {
    let idType = typeof query.id;
    if (idType !== 'string') {
      throw new Error(`Invalid resource query - The resource id must be a string instead of ${idType}`);
    }
    if (query.id === '') {
      throw new Error('Invalid resource query - The resource id cannot be an empty string');
    }
    validateIdCharacters(query.id);
    // The id takes precedence over the view, so a view would be misleading to access filters.
    if (viewIsSet) {
      throw new Error('Invalid resource query - The id and view properties cannot be used together');
    }
  }
  if (query.action === 'create' && typeof query.value.id === 'string') {
    validateIdCharacters(query.value.id);
  }
  if (query.sliceTo != null && typeof query.sliceTo !== 'number') {
    throw new Error('Invalid view query - The sliceTo property must be a number');
  }
  if (viewIsSet) {
    validateViewQuery(query, schema);
  }
  if (query.offset != null && typeof query.offset !== 'number') {
    throw new Error('Invalid view query - The offset property must be a number');
  }
  if (query.pageSize != null && typeof query.pageSize !== 'number') {
    throw new Error('Invalid view query - The pageSize property must be a number');
  }
  if (query.getCount != null && typeof query.getCount !== 'boolean') {
    throw new Error('Invalid view query - The getCount property must be a boolean');
  }
}

// Channel names use / to separate the type, id and field, so an id which contains it would
// be indistinguishable from a field of a different resource.
function validateIdCharacters(id) {
  if (id.includes('/')) {
    throw new Error('Invalid resource query - The resource id cannot contain the / character');
  }
}

function validateViewQuery(query, schema) {
  let viewType = typeof query.view;
  if (viewType !== 'string') {
    throw new Error(`Invalid view query - The view property must be a string instead of ${viewType}`);
  }
  if (query.view === '') {
    throw new Error('Invalid view query - The view property cannot be an empty string');
  }
  let viewSchema = getOwnProperty(getOwnProperty(schema, query.type).views, query.view);
  if (!viewSchema) {
    throw new Error(`Invalid view query - The view ${query.view} was not defined in the schema under the type ${query.type}`);
  }
  let hasPrimaryKeys = viewSchema.primaryFields && viewSchema.primaryFields.length > 0;
  if (hasPrimaryKeys || (viewSchema.paramFields && viewSchema.paramFields.length > 0)) {
    validateRequiredViewParams(query);
  }
  if (hasPrimaryKeys) {
    let missingFields = [];
    for (let field of viewSchema.primaryFields) {
      if (query.viewParams[field] == null) {
        missingFields.push(field);
      }
    }
    if (missingFields.length > 0) {
      throw new Error(
        `Invalid view query - The view ${
          query.view
        } under the type ${
          query.type
        } requires additional viewParams to meet primaryFields requirements. The following fields were missing or null: ${
          missingFields.join(', ')
        }`
      );
    }
  }
}

function validateRequiredViewParams(query) {
  let {viewParams} = query;
  if (viewParams == null) {
    throw new Error(`Invalid view query - The view ${query.view} under the type ${query.type} expects viewParams but it was null or undefined`);
  }
  let viewParamsType = typeof viewParams;
  if (viewParamsType !== 'object') {
    throw new Error(`Invalid view query - The view ${query.view} under the type ${query.type} expects viewParams to be an object instead of ${viewParamsType}`);
  }
}

function getUnknownFieldErrorMessage(modelName) {
  return `The field was not part of the ${modelName} model schema`;
}

function throwFieldValidationError(modelName, field, errorMessage) {
  let crudValidationError = new Error(
    `Invalid ${
      field
    }: ${
      errorMessage
    }`
  );
  crudValidationError.name = 'CRUDValidationError';
  crudValidationError.model = modelName;
  crudValidationError.field = field;
  throw crudValidationError;
}

function validateValue(modelName, field, value, constraint) {
  try {
    return constraint.validate(value);
  } catch (error) {
    throwFieldValidationError(modelName, field, error.message);
  }
}

function throwModelValidationError(modelName, errorList) {
  let crudValidationError = new Error(
    `Invalid ${modelName} record`
  );
  crudValidationError.name = 'CRUDValidationError';
  crudValidationError.model = modelName;
  crudValidationError.fieldErrors = Object.fromEntries(
    (errorList || []).map((error) => [ error.field, error.message ])
  );
  throw crudValidationError;
}

function enforceErrorCountLimit(modelName, errorList, options) {
  if (errorList.length >= options.maxErrorCount) {
    throwModelValidationError(modelName, errorList);
  }
}

function createModelValidator(modelName, modelSchemaFields, options) {
  return (record, allowPartial, throwImmediate) => {
    let errorList = [];
    let sanitizedRecord = {};
    if (allowPartial) {
      for (let [field, value] of Object.entries(record)) {
        try {
          let constraint = getOwnProperty(modelSchemaFields, field);
          if (constraint == null) {
            throwFieldValidationError(
              modelName,
              field,
              getUnknownFieldErrorMessage(modelName)
            );
          }
          sanitizedRecord[field] = validateValue(modelName, field, value, constraint);
        } catch (error) {
          if (throwImmediate) throw error;
          errorList.push(error);
        }
        enforceErrorCountLimit(modelName, errorList, options);
      }
      if (errorList.length) {
        throwModelValidationError(modelName, errorList);
      }
      return sanitizedRecord;
    }
    for (let field of Object.keys(record)) {
      try {
        if (getOwnProperty(modelSchemaFields, field) == null) {
          throwFieldValidationError(
            modelName,
            field,
            getUnknownFieldErrorMessage(modelName)
          );
        }
      } catch (error) {
        if (throwImmediate) throw error;
        errorList.push(error);
      }
      enforceErrorCountLimit(modelName, errorList, options);
    }
    for (let [field, constraint] of Object.entries(modelSchemaFields)) {
      try {
        let value = record[field];
        sanitizedRecord[field] = validateValue(modelName, field, value, constraint);
      } catch (error) {
        if (throwImmediate) throw error;
        errorList.push(error);
      }
      enforceErrorCountLimit(modelName, errorList, options);
    }
    if (errorList.length) {
      throwModelValidationError(modelName, errorList);
    }
    return sanitizedRecord;
  };
}

class TypeConstraint {
  constructor(validators, options) {
    this.validators = validators || {};
    this.options = options || {};
  }

  required() {
    return this.createSubConstraintWithValidators(
      null,
      { required: true }
    );
  }

  allowNull() {
    return this.createSubConstraintWithValidators(
      null,
      { allowNull: true }
    );
  }

  validator(fn) {
    return this.createSubConstraintWithValidators({
      validator: fn
    });
  }

  validate(value) {
    if (
      (this.options.allowNull && value === null) ||
      (!this.options.required && value === undefined)
    ) {
      return value;
    }
    for (let validator of Object.values(this.validators)) {
      value = validator.call(this, value);
    }
    return value;
  }

  toString() {
    let validatorInfo = {...this.validators};
    if (this.options.allowNull) {
      validatorInfo.allowNull = {};
    }
    if (this.options.required) {
      validatorInfo.required = {};
    }
    return `[constraint ${
      Object.entries(validatorInfo).map(
        ([key, validatorFn]) => {
          return `${
            key
          }${
            Array.isArray(validatorFn.args) && validatorFn.args.length ? `(${validatorFn.args})` : ''
          }`;
        }
      ).join(', ')
    }]`;
  }
}

const ALPHANUM_REGEX = /^[0-9a-zA-Z]*$/;
const LOWERCASE_REGEX = /^[^A-Z]*$/;
const UPPERCASE_REGEX = /^[^a-z]*$/;
const EMAIL_REGEX = /^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$/i;

const UUID_REGEXES = {
  3: /^[0-9A-F]{8}-[0-9A-F]{4}-3[0-9A-F]{3}-[0-9A-F]{4}-[0-9A-F]{12}$/i,
  4: /^[0-9A-F]{8}-[0-9A-F]{4}-4[0-9A-F]{3}-[89AB][0-9A-F]{3}-[0-9A-F]{12}$/i,
  5: /^[0-9A-F]{8}-[0-9A-F]{4}-5[0-9A-F]{3}-[89AB][0-9A-F]{3}-[0-9A-F]{12}$/i,
  all: /^[0-9A-F]{8}-[0-9A-F]{4}-[0-9A-F]{4}-[0-9A-F]{4}-[0-9A-F]{12}$/i
};

let stringValidators = {
  string: (arg) => {
    return (value) => {
      if (typeof value !== 'string') {
        throw new Error('Value must be a string');
      }
      return value;
    };
  },
  min: (arg) => {
    return function (value) {
      if (value.length < arg) {
        throw new Error(`Value must be at least ${arg} character${arg === 1 ? '' : 's'} in length`);
      }
      return value;
    };
  },
  max: (arg) => {
    return function (value) {
      if (value.length > arg) {
        throw new Error(`Value cannot exceed ${arg} character${arg === 1 ? '' : 's'} in length`);
      }
      return value;
    };
  },
  length: (arg) => {
    return function (value) {
      if (value.length !== arg) {
        throw new Error(`Value must be ${arg} character${arg === 1 ? '' : 's'} long`);
      }
      return value;
    };
  },
  alphanum: (arg) => {
    return (value) => {
      if (!value.match(ALPHANUM_REGEX)) {
        throw new Error('Value must be alphanumeric');
      }
      return value;
    };
  },
  regex: (argA, argB) => {
    let regex = new RegExp(argA, argB);
    return (value) => {
      if (!value.match(regex)) {
        throw new Error('Value must adhere to the required regular expression format');
      }
      return value;
    };
  },
  email: (arg) => {
    return (value) => {
      if (!value.match(EMAIL_REGEX)) {
        throw new Error('Value must be an email address');
      }
      return value;
    };
  },
  lowercase: (arg) => {
    return (value) => {
      if (!value.match(LOWERCASE_REGEX)) {
        throw new Error('Value must be in lowercase');
      }
      return value;
    };
  },
  uppercase: (arg) => {
    return (value) => {
      if (!value.match(UPPERCASE_REGEX)) {
        throw new Error('Value must be in uppercase');
      }
      return value;
    };
  },
  enum: (arg) => {
    if (!Array.isArray(arg)) {
      throw new Error('The enum constraint must be given an array of allowed values');
    }
    return (value) => {
      if (!arg.includes(value)) {
        throw new Error(`Value must be one of the following: ${arg.join(', ')}`);
      }
      return value;
    };
  },
  uuid: (arg) => {
    let regex = getOwnProperty(UUID_REGEXES, String(arg ?? 'all'));
    if (!regex) {
      throw new Error(`The uuid constraint does not support version ${arg} - It must be 3, 4, 5 or unspecified`);
    }
    return (value) => {
      if (!value.match(regex)) {
        throw new Error(
          `Value must be a UUID${
            arg ? ` (v${arg})` : ''
          }`
        );
      }
      return value;
    };
  },
  multi: () => {
    return (value) => {
      return value;
    };
  },
  blob: () => {
    return (value) => {
      return value;
    };
  }
};

class StringTypeConstraint extends TypeConstraint {
  createSubConstraintWithValidators(newValidators, options) {
    return new StringTypeConstraint(
      {
        ...this.validators,
        ...newValidators
      },
      {
        ...this.options,
        ...options
      }
    );
  }

  createSubConstraint(constraintName, args, options) {
    let newValidators = {};
    if (constraintName != null) {
      let validatorFn = stringValidators[constraintName](...args);
      validatorFn.args = args;
      newValidators[constraintName] = validatorFn;
    }
    return this.createSubConstraintWithValidators(newValidators, options);
  }

  min(...args) {
    return this.createSubConstraint('min', args);
  }

  max(...args) {
    return this.createSubConstraint('max', args);
  }

  length(...args) {
    return this.createSubConstraint('length', args);
  }

  alphanum() {
    return this.createSubConstraint('alphanum', []);
  }

  regex(...args) {
    return this.createSubConstraint('regex', args);
  }

  email() {
    return this.createSubConstraint('email', []);
  }

  lowercase() {
    return this.createSubConstraint('lowercase', []);
  }

  uppercase() {
    return this.createSubConstraint('uppercase', []);
  }

  enum(...args) {
    return this.createSubConstraint('enum', args);
  }

  uuid(...args) {
    return this.createSubConstraint('uuid', args);
  }

  multi() {
    return this.createSubConstraint('multi', [], { multi: true });
  }

  blob() {
    return this.createSubConstraint('blob', [], { blob: true });
  }
}

let numberValidators = {
  number: (arg) => {
    return (value) => {
      if (typeof value !== 'number') {
        throw new Error('Value must be a number');
      }
      return value;
    };
  },
  min: (arg) => {
    return (value) => {
      if (value < arg) {
        throw new Error(`Value must be at least ${arg}`);
      }
      return value;
    };
  },
  max: (arg) => {
    return (value) => {
      if (value > arg) {
        throw new Error(`Value cannot exceed ${arg}`);
      }
      return value;
    };
  },
  integer: (arg) => {
    return (value) => {
      if (!Number.isInteger(value)) {
        throw new Error('Value must be an integer');
      }
      return value;
    };
  }
};

class NumberTypeConstraint extends TypeConstraint {
  createSubConstraintWithValidators(newValidators, options) {
    return new NumberTypeConstraint(
      {
        ...this.validators,
        ...newValidators
      },
      {
        ...this.options,
        ...options
      }
    );
  }

  createSubConstraint(constraintName, args, options) {
    let newValidators = {};
    if (constraintName != null) {
      let validatorFn = numberValidators[constraintName](...args);
      validatorFn.args = args;
      newValidators[constraintName] = validatorFn;
    }
    return this.createSubConstraintWithValidators(newValidators, options);
  }

  min(...args) {
    return this.createSubConstraint('min', args);
  }

  max(...args) {
    return this.createSubConstraint('max', args);
  }

  integer() {
    return this.createSubConstraint('integer', []);
  }
}

let booleanValidators = {
  boolean: (arg) => {
    return (value) => {
      if (typeof value !== 'boolean') {
        throw new Error('Value must be a boolean');
      }
      return value;
    };
  }
};

class BooleanTypeConstraint extends TypeConstraint {
  createSubConstraintWithValidators(newValidators, options) {
    return new BooleanTypeConstraint(
      {
        ...this.validators,
        ...newValidators
      },
      {
        ...this.options,
        ...options
      }
    );
  }
}

class AnyTypeConstraint extends TypeConstraint {
  // Other types reject missing values through their type validator, but this one has none.
  validate(value) {
    if (
      this.options.required &&
      (value === undefined || (value === null && !this.options.allowNull))
    ) {
      throw new Error('Value is required');
    }
    return super.validate(value);
  }

  createSubConstraintWithValidators(newValidators, options) {
    return new AnyTypeConstraint(
      {
        ...this.validators,
        ...newValidators
      },
      {
        ...this.options,
        ...options
      }
    );
  }
}

let typeBuilder = {
  string: () => {
    return new StringTypeConstraint({
      string: stringValidators.string()
    });
  },
  number: () => {
    return new NumberTypeConstraint({
      number: numberValidators.number()
    });
  },
  boolean: () => {
    return new BooleanTypeConstraint({
      boolean: booleanValidators.boolean()
    });
  },
  any: () => {
    return new AnyTypeConstraint();
  }
};

module.exports = {
  validateQuery,
  getOwnProperty,
  createModelValidator,
  typeBuilder
};
