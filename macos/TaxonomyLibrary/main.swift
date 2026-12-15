import AppKit

// Build-time executable/config paths come from the application bundle, never
// from untrusted launcher contents. A serial queue bounds Finder multi-open work.
final class Delegate: NSObject, NSApplicationDelegate {
    let queue = DispatchQueue(label: "org.hesperomys.library.open")

    func application(_ sender: NSApplication, openFiles filenames: [String]) {
        queue.async {
            guard let python = Bundle.main.object(forInfoDictionaryKey: "TaxonomyPython") as? String,
                  let config = Bundle.main.object(forInfoDictionaryKey: "TaxonomyConfig") as? String,
                  let repository = Bundle.main.object(forInfoDictionaryKey: "TaxonomyRepository") as? String else { return }
            for filename in filenames {
                let process = Process()
                process.executableURL = URL(fileURLWithPath: python)
                process.currentDirectoryURL = URL(fileURLWithPath: repository)
                process.arguments = ["-m", "taxonomy.library", "--config", config, "open", filename]
                var environment = ProcessInfo.processInfo.environment
                environment["CLIRM_READONLY"] = "1"
                process.environment = environment
                let errors = Pipe()
                process.standardError = errors
                do {
                    try process.run()
                    let data = errors.fileHandleForReading.readDataToEndOfFile()
                    process.waitUntilExit()
                    if process.terminationStatus != 0 {
                        self.showError(String(data: data, encoding: .utf8) ?? "Unable to open document")
                    }
                } catch { self.showError(error.localizedDescription) }
            }
            DispatchQueue.main.async { sender.reply(toOpenOrPrint: .success) }
        }
    }

    func showError(_ message: String) {
        DispatchQueue.main.sync {
            let alert = NSAlert()
            alert.messageText = "Unable to open taxonomy document"
            alert.addButton(withTitle: "Close")

            let details = NSScrollView(frame: NSRect(x: 0, y: 0, width: 500, height: 240))
            details.borderType = .bezelBorder
            details.hasVerticalScroller = true

            let text = NSTextView(frame: details.contentView.bounds)
            text.isEditable = false
            text.isSelectable = true
            text.isVerticallyResizable = true
            text.autoresizingMask = [.width]
            text.textContainer?.widthTracksTextView = true
            text.textContainerInset = NSSize(width: 6, height: 6)
            text.font = .monospacedSystemFont(ofSize: NSFont.smallSystemFontSize, weight: .regular)
            text.string = message
            text.setAccessibilityLabel("Error details")
            details.documentView = text
            alert.accessoryView = details
            alert.runModal()
        }
    }
}

let app = NSApplication.shared
let delegate = Delegate()
app.delegate = delegate
app.setActivationPolicy(.accessory)
app.run()
