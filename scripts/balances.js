/**
 * Optimized XRPL Ledger Balance Retrieval Script
 * Improved for Security, Performance, and Stability
 */

const axios = require('axios');

// Constants for XRPL API endpoints
const DATA_API_BASE = 'https://data.ripple.com/v2/ledgers';
const RPC_ENDPOINT = 'https://s2.ripple.com:51234';

// State configuration
const config = {
  account: null,
  hotwallets: [],
  date: '',
  ledger: null
};

/**
 * Parses command line arguments safely
 */
const parseArgs = () => {
  process.argv.slice(2).forEach(arg => {
    const splitIndex = arg.indexOf(':');
    if (splitIndex === -1) return;

    const key = arg.substring(0, splitIndex);
    const value = arg.substring(splitIndex + 1);

    switch (key) {
      case 'account':
        config.account = value;
        break;
      case 'hotwallets':
        config.hotwallets = value.split(',');
        break;
      case 'date':
        config.date = `/${value}`;
        break;
      case 'ledger':
        config.ledger = value;
        break;
    }
  });
};

/**
 * Fetches gateway balances via XRPL RPC
 */
const getBalances = async (ledgerIndex) => {
  try {
    const response = await axios.post(RPC_ENDPOINT, {
      method: 'gateway_balances',
      params: [{
        account: config.account,
        ledger_index: ledgerIndex || "validated",
        hotwallet: config.hotwallets,
        strict: true
      }]
    });

    const { result } = response.data;

    if (!result || result.status === 'error') {
      console.error('RPC Error:', result?.error_message || 'Unknown RPC error');
      return;
    }

    console.log(`\nLedger Hash: ${result.ledger_hash}`);
    if (config.ledger && config.ledger != result.ledger_index) {
      console.warn(`WARNING - Ledger index mismatch: Expected ${config.ledger}, got ${result.ledger_index}`);
    }

    const sections = ['assets', 'balances', 'obligations'];
    sections.forEach(section => {
      if (result[section]) {
        console.log(`\n${section.toUpperCase()}:`);
        console.log(JSON.stringify(result[section], null, 2));
      }
    });

  } catch (error) {
    console.error('Failed to connect to XRPL RPC:', error.message);
  }
};

/**
 * Main execution flow
 */
const main = async () => {
  parseArgs();

  if (!config.account) {
    console.error('Error: account is required. Usage: account:ADDRESS');
    return;
  }

  if (config.ledger) {
    await getBalances(config.ledger);
  } else {
    try {
      const url = `${DATA_API_BASE}${config.date}`;
      const response = await axios.get(url);
      const { ledger } = response.data;

      if (ledger) {
        console.log(`Ledger Index: ${ledger.ledger_index}`);
        console.log(`Close Time: ${ledger.close_time_human}`);
        await getBalances(ledger.ledger_index);
      } else {
        console.log('No ledger information found for the given date.');
      }
    } catch (error) {
      console.error('Data API Error:', error.response?.data || error.message);
    }
  }
};

// Start script
main();
