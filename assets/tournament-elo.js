(function(root){
  'use strict';

  const START_RATING = 1500;
  const K_FACTOR = 32;
  const scores = {'1:0':1, '0:1':0, '½:½':0.5};

  function calculateElo(category){
    const ratings = new Map();
    const profiles = new Map();
    function ensurePlayer(name){
      if (!name || profiles.has(name)) return;
      const before = category.initialRatings?.[name] ?? START_RATING;
      ratings.set(name, before);
      profiles.set(name, {before, after:before, delta:0, games:new Map()});
    }

    (category.standings || []).forEach(([, name]) => ensurePlayer(name));
    (category.rounds || []).forEach((games, index) => {
      const pending = [];
      games.forEach(([white, black, result]) => {
        ensurePlayer(white);
        ensurePlayer(black);
        if (!white || !black || !Object.hasOwn(scores, result)) return;
        const whiteRating = ratings.get(white);
        const blackRating = ratings.get(black);
        const expected = 1 / (1 + 10 ** ((blackRating - whiteRating) / 400));
        const delta = K_FACTOR * (scores[result] - expected);
        pending.push([white, whiteRating, delta], [black, blackRating, -delta]);
      });
      pending.forEach(([name, before, delta]) => {
        const after = before + delta;
        ratings.set(name, after);
        profiles.get(name).games.set(index + 1, {
          before:Math.round(before), delta:Math.round(delta), after:Math.round(after)
        });
      });
    });

    profiles.forEach((profile, name) => {
      profile.after = Math.round(ratings.get(name));
      profile.delta = profile.after - profile.before;
    });
    return profiles;
  }

  root.TournamentElo = {calculateElo, START_RATING};
  if (typeof module !== 'undefined' && module.exports) module.exports = root.TournamentElo;
})(typeof window !== 'undefined' ? window : globalThis);
