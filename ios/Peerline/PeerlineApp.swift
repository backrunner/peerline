import SwiftUI

@main
struct PeerlineApp: App {
    @StateObject private var model = AppModel()
    @Environment(\.scenePhase) private var phase

    var body: some Scene {
        WindowGroup {
            TabView(selection: $model.tab) {
                NavigationStack { SendView(model: model, transfer: model.sender) }
                    .tabItem { Label("Send", systemImage: "paperplane") }.tag(AppModel.Tab.send)
                NavigationStack { ReceiveView(model: model, transfer: model.receiver) }
                    .tabItem { Label("Receive", systemImage: "antenna.radiowaves.left.and.right") }.tag(AppModel.Tab.receive)
                NavigationStack { InboxView(model: model, directory: model.store.inbox) }
                    .tabItem { Label("Inbox", systemImage: "tray.full") }.tag(AppModel.Tab.inbox)
            }
            .peerTabBarMinimizesOnScroll()
            .tint(.peerAccent)
            .alert("File access", isPresented: Binding(get: { model.fileError != nil }, set: { if !$0 { model.fileError = nil } })) {
                Button("OK") { model.fileError = nil }
            } message: { Text(model.fileError ?? "") }
            .onChange(of: phase) { _, phase in
                model.sender.sceneChanged(phase)
                model.receiver.sceneChanged(phase)
            }
        }
    }
}

private extension View {
    @ViewBuilder func peerTabBarMinimizesOnScroll() -> some View {
        if #available(iOS 26.0, *) {
            tabBarMinimizeBehavior(.onScrollDown)
        } else {
            self
        }
    }
}
