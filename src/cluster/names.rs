//! Job IDs that people can read and tell apart, such as `brisk-fern-k3f9a2x7`.
//! They are unique without asking anybody.
use anyhow::Result;

const ADJECTIVES: &[&str] = &[
    "able", "active", "adept", "aerial", "agile", "airy", "alert", "alpine", "amber", "amused", "aqua", "arctic",
    "astral", "auburn", "awake", "azure", "balmy", "benign", "blue", "bold", "bouncy", "brave", "breezy", "bright",
    "brisk", "bronze", "bubbly", "busy", "calm", "candid", "cheery", "chill", "chilly", "clear", "clever", "cloudy",
    "comfy", "cool", "copper", "coral", "cozy", "crafty", "curly", "dainty", "dandy", "dapper", "daring", "deft",
    "dewy", "dreamy", "eager", "early", "easy", "elated", "epic", "fair", "fancy", "fine", "fleet", "floral", "fluffy",
    "fond", "free", "fresh", "frosty", "funky", "funny", "fuzzy", "gentle", "glad", "glossy", "golden", "good",
    "grand", "grassy", "great", "green", "happy", "hardy", "hazel", "hazy", "hearty", "hidden", "honest", "humble",
    "hushed", "icy", "jade", "jaunty", "jolly", "joyful", "just", "keen", "kind", "kindly", "leafy", "light", "lilac",
    "limber", "lively", "lofty", "lovely", "lucent", "lucid", "lucky", "lunar", "magic", "marine", "mellow", "merry",
    "mild", "misty", "modern", "modest", "mossy", "muted", "navy", "neat", "new", "nice", "nifty", "nimble", "noble",
    "orange", "pale", "pastel", "perky", "pink", "placid", "plucky", "plush", "poetic", "polite", "prime", "proud",
    "quick", "quiet", "rainy", "rapid", "rare", "ready", "real", "regal", "rocky", "rosy", "round", "royal", "ruby",
    "rural", "rustic", "sandy", "serene", "shiny", "shy", "silky", "silver", "sleek", "sleepy", "small", "smart",
    "smooth", "snowy", "snug", "soft", "solar", "solid", "sound", "spare", "speedy", "spring", "spry", "starry",
    "steady", "still", "sunny", "sure", "sweet", "swift", "tall", "teal", "tidy", "tiny", "toasty", "true", "trusty",
    "upbeat", "velvet", "violet", "vivid", "warm", "wavy", "wild", "windy", "winter", "wise", "witty", "woolly",
    "worthy", "young", "zesty",
];

const PLANTS: &[&str] = &[
    "acacia", "agave", "alder", "alfalfa", "almond", "aloe", "alyssum", "anise", "apple", "apricot", "arnica",
    "arugula", "ash", "aspen", "aster", "azalea", "balsam", "bamboo", "baobab", "barley", "basil", "bay", "bean",
    "beech", "begonia", "birch", "bluet", "borage", "boxwood", "bramble", "burdock", "cacao", "cactus", "caraway",
    "carob", "carrot", "cassava", "catmint", "catnip", "cattail", "cedar", "celosia", "chard", "chicory", "chili",
    "chive", "citron", "citrus", "clover", "cocoa", "coffee", "coleus", "corn", "cosmos", "cress", "crocus", "currant",
    "cypress", "dahlia", "daikon", "daisy", "damson", "dogwood", "durian", "elder", "elm", "endive", "fava", "fennel",
    "fern", "fig", "fir", "flax", "freesia", "garlic", "gentian", "gerbera", "ginkgo", "gourd", "grape", "grass",
    "guava", "hazel", "heather", "hickory", "holly", "hops", "hosta", "hyssop", "iris", "ivy", "jasmine", "jonquil",
    "juniper", "kale", "kiwi", "larch", "laurel", "leek", "lemon", "lentil", "lettuce", "lilac", "lily", "lime",
    "linden", "lobelia", "loquat", "lotus", "lovage", "lupine", "lychee", "maize", "mallow", "mango", "maple",
    "millet", "mimosa", "mint", "moss", "mullein", "mustard", "myrtle", "nettle", "nutmeg", "oak", "oat", "okra",
    "olive", "onion", "orchid", "oregano", "palm", "papaya", "papyrus", "parsley", "parsnip", "pea", "peach", "pear",
    "pecan", "pepper", "petunia", "phlox", "pine", "plum", "poppy", "potato", "privet", "pumpkin", "quince", "radish",
    "redbud", "redwood", "reed", "rhubarb", "rice", "rose", "roselle", "rowan", "rue", "rye", "saffron", "sage",
    "sago", "salvia", "sedge", "sedum", "sequoia", "sesame", "sorghum", "sorrel", "spelt", "spinach", "spruce",
    "squash", "stevia", "sumac", "sundew", "tansy", "taro", "tea", "teak", "thistle", "thyme", "tomato", "tulip",
    "turnip", "vanilla", "verbena", "viola", "violet", "walnut", "wasabi", "wheat", "willow", "yarrow", "yew", "yucca",
    "zinnia",
];

pub(super) fn job_id() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("cannot generate a job ID: {e}"))?;
    let mut rest = u128::from_le_bytes(bytes);
    let mut next = |choices: usize| {
        let choices = choices as u128;
        let choice = rest % choices;
        rest /= choices;
        usize::try_from(choice).unwrap_or_default()
    };
    let adjective = ADJECTIVES.get(next(ADJECTIVES.len())).copied().unwrap_or_default();
    let plant = PLANTS.get(next(PLANTS.len())).copied().unwrap_or_default();
    let end: String = (0..8).filter_map(|_| char::from_digit(u32::try_from(next(36)).ok()?, 36)).collect();
    Ok(format!("{adjective}-{plant}-{end}"))
}

#[test]
fn job_ids_are_readable_and_differ() -> Result<()> {
    for words in [ADJECTIVES, PLANTS] {
        assert_eq!(words.len(), 200);
        assert!(words.windows(2).all(|w| w[0] < w[1]));
        assert!(words.iter().all(|w| (2..=8).contains(&w.len()) && w.bytes().all(|b| b.is_ascii_lowercase())));
    }
    let ids: std::collections::HashSet<_> = (0..1000).map(|_| job_id()).collect::<Result<_>>()?;
    assert_eq!(ids.len(), 1000);
    for id in &ids {
        super::check_id(id)?;
        let parts: Vec<_> = id.split('-').collect();
        assert!(parts.len() == 3 && parts[2].len() == 8, "{id}");
    }
    Ok(())
}
