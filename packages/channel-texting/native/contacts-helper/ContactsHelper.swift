import Contacts
import Foundation

struct HelperContact: Encodable {
  let externalId: String
  let displayName: String?
  let phones: [String]
  let emails: [String]
}

struct HelperResponse: Encodable {
  let status: String
  let contacts: [HelperContact]?
}

func mapAuthorizationStatus(_ status: CNAuthorizationStatus) -> String {
  switch status {
  case .authorized:
    return "authorized"
  case .denied:
    return "denied"
  case .restricted:
    return "restricted"
  case .notDetermined:
    return "not_determined"
  @unknown default:
    if #available(macOS 14.0, *), status.rawValue == 4 {
      return "authorized"
    }
    return "denied"
  }
}

func writeJsonResponse(_ response: HelperResponse) {
  let encoder = JSONEncoder()
  encoder.outputFormatting = [.sortedKeys]
  do {
    let data = try encoder.encode(response)
    if let json = String(data: data, encoding: .utf8) {
      FileHandle.standardOutput.write(Data((json + "\n").utf8))
    }
  } catch {
    fputs("{\"error\":\"json_encode_failed\"}\n", stderr)
    exit(1)
  }
}

func trimmedOrNil(_ raw: String?) -> String? {
  guard let value = raw?.trimmingCharacters(in: .whitespacesAndNewlines), !value.isEmpty else {
    return nil
  }
  return value
}

func fetchAuthorizedContacts() -> [HelperContact] {
  let store = CNContactStore()
  let keys: [CNKeyDescriptor] = [
    CNContactIdentifierKey as CNKeyDescriptor,
    CNContactFormatter.descriptorForRequiredKeys(for: .fullName),
    CNContactNicknameKey as CNKeyDescriptor,
    CNContactOrganizationNameKey as CNKeyDescriptor,
    CNContactPhoneNumbersKey as CNKeyDescriptor,
    CNContactEmailAddressesKey as CNKeyDescriptor,
  ]
  let request = CNContactFetchRequest(keysToFetch: keys)
  var results: [HelperContact] = []

  do {
    try store.enumerateContacts(with: request) { contact, _ in
      let formatted = trimmedOrNil(CNContactFormatter.string(from: contact, style: .fullName))
      let fallback = trimmedOrNil(contact.nickname) ?? trimmedOrNil(contact.organizationName)
      let displayName = formatted ?? fallback
      let phones = contact.phoneNumbers.compactMap { trimmedOrNil($0.value.stringValue) }
      let emails = contact.emailAddresses.compactMap { trimmedOrNil($0.value as String) }
      if !phones.isEmpty || !emails.isEmpty {
        results.append(
          HelperContact(
            externalId: contact.identifier,
            displayName: displayName,
            phones: phones,
            emails: emails
          )
        )
      }
    }
  } catch {
    return []
  }

  return results
}

let args = Array(CommandLine.arguments.dropFirst())
guard let mode = args.first, args.count == 1 else {
  fputs("{\"error\":\"usage: mnevie-contacts-helper [--status|--request|--fetch]\"}\n", stderr)
  exit(2)
}

switch mode {
case "--status":
  let status = CNContactStore.authorizationStatus(for: .contacts)
  writeJsonResponse(HelperResponse(status: mapAuthorizationStatus(status), contacts: nil))

case "--request":
  let initialStatus = CNContactStore.authorizationStatus(for: .contacts)
  if initialStatus == .notDetermined {
    let store = CNContactStore()
    let semaphore = DispatchSemaphore(value: 0)
    store.requestAccess(for: .contacts) { _, _ in
      semaphore.signal()
    }
    _ = semaphore.wait(timeout: .now() + 60)
  }
  let finalStatus = CNContactStore.authorizationStatus(for: .contacts)
  writeJsonResponse(HelperResponse(status: mapAuthorizationStatus(finalStatus), contacts: nil))

case "--fetch":
  let currentStatus = CNContactStore.authorizationStatus(for: .contacts)
  let mapped = mapAuthorizationStatus(currentStatus)
  if mapped != "authorized" {
    writeJsonResponse(HelperResponse(status: mapped, contacts: []))
  } else {
    let contacts = fetchAuthorizedContacts()
    writeJsonResponse(HelperResponse(status: "authorized", contacts: contacts))
  }

default:
  fputs("{\"error\":\"unknown_flag\"}\n", stderr)
  exit(2)
}
