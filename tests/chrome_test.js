import { Builder, By, until, logging } from 'selenium-webdriver';
import chrome from 'selenium-webdriver/chrome.js';

async function runTest() {
  // Configure Chrome options for headless mode
  const options = new chrome.Options();
  options.addArguments('--headless=new');
  options.addArguments('--no-sandbox');
  options.addArguments('--disable-dev-shm-usage');
  options.addArguments('--disable-gpu');

  // Enable browser logging
  const prefs = new logging.Preferences();
  prefs.setLevel(logging.Type.BROWSER, logging.Level.ALL);

  // Build the driver
  const driver = await new Builder()
    .forBrowser('chrome')
    .setChromeOptions(options)
    .setLoggingPrefs(prefs)
    .build();

  try {
    console.log('Starting Chrome test...');

    // Navigate to the demo page
    await driver.get('http://localhost:8080');
    console.log('Loaded page');

    // Wait a bit for the workers to start and communicate
    await driver.sleep(3000);

    // Get console logs
    const logs = await driver.manage().logs().get('browser');

    // Print all logs
    console.log('\n=== Browser Console Logs ===');
    logs.forEach(log => {
      console.log(`[${log.level.name}] ${log.message}`);
    });

    // Check for expected messages
    const logMessages = logs.map(log => log.message).join('\n');

    const hasProducerStarted = logMessages.includes('Producer worker initialized');
    const hasConsumerStarted = logMessages.includes('Consumer worker initialized');
    const hasProduced = logMessages.includes('Produced: Message');
    const hasConsumed = logMessages.includes('Consumed by Rust: Message');

    console.log('\n=== Test Results ===');
    console.log(`Producer started: ${hasProducerStarted}`);
    console.log(`Consumer started: ${hasConsumerStarted}`);
    console.log(`Message produced: ${hasProduced}`);
    console.log(`Message consumed: ${hasConsumed}`);

    if (hasProducerStarted && hasConsumerStarted && hasProduced && hasConsumed) {
      console.log('\n✅ Test passed - Ring buffer communication working!');
      process.exit(0);
    } else {
      console.error('\n❌ Test failed - Missing expected messages');
      process.exit(1);
    }

  } catch (error) {
    console.error('Test error:', error);
    process.exit(1);
  } finally {
    await driver.quit();
  }
}

runTest();
