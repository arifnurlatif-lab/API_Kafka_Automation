import static com.kms.katalon.core.testobject.ObjectRepository.findTestObject
import com.kms.katalon.core.webservice.keyword.WSBuiltInKeywords as WS
import com.kms.katalon.core.util.KeywordUtil
import com.kms.katalon.core.webui.keyword.WebUiBuiltInKeywords as WebUI

def response = WS.sendRequest(findTestObject('Object Repository/CreateUser_Producer'))
WS.verifyResponseStatusCode(response, 201)
KeywordUtil.logInfo("Proses Producer Berhasil: Status 201 Created")

def responseGet = WS.sendRequest(findTestObject('Object Repository/GetPost_Consumer'))
WS.verifyResponseStatusCode(responseGet, 200)
KeywordUtil.logInfo("Proses Consumer API Berhasil: Status 200 OK")

String kafkaMessage = CustomKeywords.'com.kafka.KafkaHandler.consumeMessage'('test-topic', 'localhost:9092')

if (kafkaMessage != null && !kafkaMessage.isEmpty()) {
	KeywordUtil.logInfo("Kafka Consumer Berhasil menerima pesan: " + kafkaMessage)
} else {
	KeywordUtil.markWarning("Kafka Consumer: Tidak ada pesan diterima")
}