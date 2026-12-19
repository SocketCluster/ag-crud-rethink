// The s flag is needed because ids and view params can contain line terminators.
let channelViewParamsRegex = /^([^\(]*)\((.*)\):([^:]*)$/s;
let crudChannelRegex = /^crud>(.*)$/s;

module.exports.isCRUDChannel = function (channelName) {
  return typeof channelName === 'string' && crudChannelRegex.test(channelName);
};

// Returns null if the channel name is not a valid CRUD channel name. Use isCRUDChannel to
// tell a malformed CRUD channel, which must be blocked, from an unrelated one.
module.exports.parseChannelResourceQuery = function (channelName) {
  if (typeof channelName !== 'string') {
    return null;
  }
  let channelMatches = channelName.match(crudChannelRegex);
  if (channelMatches && channelMatches[1]) {
    let resourceString = channelMatches[1];

    let viewMatches = resourceString.match(channelViewParamsRegex);
    if (viewMatches) {
      // If resource is a view.
      let viewResource = {
        view: viewMatches[1],
        type: viewMatches[3]
      }
      try {
        viewResource.viewParams = JSON.parse(viewMatches[2]);
      } catch (e) {}

      return viewResource;
    }
    // If resource is a simple model. Its id may contain a colon.
    let resourceParts = resourceString.split('/');
    if (resourceParts.length > 3) return null;
    let modelResource = {
      type: resourceParts[0]
    };
    if (resourceParts[1] !== undefined) {
      modelResource.id = resourceParts[1];
    }
    if (resourceParts[2] !== undefined) {
      modelResource.field = resourceParts[2];
    }
    return modelResource;
  }
  return null;
};
