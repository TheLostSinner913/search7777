# PowerShell script to test the BookDone API

# Test data
$testData = @{
    email = "test@example.com"
    pol = "CNSHA"
    pod = "USNYC"
    boxCount = "2"
    cntrType = "20GP"
    account = "testAccount"
    price = "1500"
    det = "7"
    etd = "2025-08-20"
    bn = "TEST123456"
    shipName = "TEST VESSEL"
    costumerNumber = "CUST001"
} | ConvertTo-Json

Write-Host "Testing BookDone API..."
Write-Host "Test data: $testData"

# Test sync endpoint first
Write-Host "`nTesting sync endpoint..."
try {
    $response = Invoke-RestMethod -Uri "http://localhost:7777/email/BookDone/sync" -Method POST -Body $testData -ContentType "application/json"
    Write-Host "Sync response: $response"
} catch {
    Write-Host "Sync endpoint error: $($_.Exception.Message)"
    Write-Host "Response: $($_.Exception.Response)"
}

# Test async endpoint
Write-Host "`nTesting async endpoint..."
try {
    $response = Invoke-RestMethod -Uri "http://localhost:7777/email/BookDone" -Method POST -Body $testData -ContentType "application/json"
    Write-Host "Async response: $response"
} catch {
    Write-Host "Async endpoint error: $($_.Exception.Message)"
    Write-Host "Response: $($_.Exception.Response)"
}

Write-Host "`nTest completed."
