import { render } from "@testing-library/react";
import { ReactElement } from "react";
import { MemoryRouter } from "react-router";
import { ChatProvider } from "../context/ChatSession";

/** Renders a component inside a router and the chat session, like it runs in the app shell. */
export function renderInApp(ui: ReactElement, route = "/app/ask") {
  return render(
    <MemoryRouter initialEntries={[route]}>
      <ChatProvider>{ui}</ChatProvider>
    </MemoryRouter>,
  );
}
