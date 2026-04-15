const IP = "localhost"; 

const PROCESSING_STATS_API_URL = `http://${IP}:8100/stats`
const ANALYZER_API_URL = {
    stats: `http://${IP}:8110/stats`,
    sectors: `http://${IP}:8110/race/sectors?index=0`,
    laps: `http://${IP}:8110/race/laps?index=0`
}
// NEW: Health Check URL
const HEALTH_API_URL = `http://${IP}:8120/status`

const makeReq = (url, cb) => {
    fetch(url)
        .then(res => res.json())
        .then((result) => {
            console.log("Received data from " + url, result)
            cb(result);
        }).catch((error) => {
            updateErrorMessages(error.message)
        })
}

// Helper to calculate "X seconds ago"
const getTimeSince = (dateString) => {
    const lastUpdate = new Date(dateString);
    const now = new Date();
    const secondsAgo = Math.round((now - lastUpdate) / 1000);
    return secondsAgo > 0 ? `${secondsAgo} seconds ago` : "Just now";
}

const updateHealthUI = (result) => {
    // Update individual service statuses
    document.getElementById("health-receiver").innerText = result.receiver;
    document.getElementById("health-storage").innerText = result.storage;
    document.getElementById("health-processing").innerText = result.processing;
    document.getElementById("health-analyzer").innerText = result.analyzer;
    
    // Update the "Last Updated" relative time
    document.getElementById("health-last-updated").innerText = getTimeSince(result.last_update);

    // Optional: Color coding
    const statuses = ["receiver", "storage", "processing", "analyzer"];
    statuses.forEach(s => {
        const el = document.getElementById(`health-${s}`);
        el.style.color = result[s] === "Up" ? "green" : "red";
        el.style.fontWeight = "bold";
    });
}

const updateCodeDiv = (result, elemId) => {
    const elem = document.getElementById(elemId);
    if (elem) {
        elem.innerText = JSON.stringify(result, null, 2);
    }
}

const getLocaleDateStr = () => (new Date()).toLocaleString()

const getStats = () => {
    document.getElementById("last-updated-value").innerText = getLocaleDateStr()
    
    // Existing Stats calls
    makeReq(PROCESSING_STATS_API_URL, (result) => updateCodeDiv(result, "processing-stats"))
    makeReq(ANALYZER_API_URL.stats, (result) => updateCodeDiv(result, "analyzer-stats"))
    makeReq(ANALYZER_API_URL.sectors, (result) => updateCodeDiv(result, "event-sectors"))
    makeReq(ANALYZER_API_URL.laps, (result) => updateCodeDiv(result, "event-laps"))
    
    // NEW: Health Check call
    makeReq(HEALTH_API_URL, (result) => updateHealthUI(result))
}

const updateErrorMessages = (message) => {
    const id = Date.now()
    const msg = document.createElement("div")
    msg.id = `error-${id}`
    msg.innerHTML = `<p>Something happened at ${getLocaleDateStr()}!</p><code>${message}</code>`
    document.getElementById("messages").style.display = "block"
    document.getElementById("messages").prepend(msg)
    setTimeout(() => {
        const elem = document.getElementById(`error-${id}`)
        if (elem) { elem.remove() }
    }, 7000)
}

const setup = () => {
    getStats()
    setInterval(() => getStats(), 4000) 
}

document.addEventListener('DOMContentLoaded', setup)