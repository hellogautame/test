# CA Firm Work Tracker

This project is a simple desktop-like application for a CA firm to manage work items. It consists of a FastAPI backend API and a simple web-based frontend.

## Project Structure

- `backend/`: Contains the FastAPI application, including the API endpoints, database models, and Dockerfile.
- `frontend/`: Contains the user interface, built with HTML, CSS, and JavaScript.
- `docker-compose.yml`: A Docker Compose file to easily run the backend service.

## How to Run the Application

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/) must be installed on your system.

### 1. Run the Backend

1.  Open a terminal in the root directory of the project.
2.  Run the following command to build and start the backend service:

    ```bash
    docker-compose up --build
    ```

    The backend API will be running at `http://localhost:8000`.

### 2. Use the Frontend

1.  Navigate to the `frontend/` directory.
2.  Open the `index.html` file in your web browser.

You can now use the application to create, read, update, and delete work items.

## API Endpoints

The backend provides the following API endpoints:

- `POST /works/`: Create a new work item.
- `GET /works/`: Get a list of all work items.
- `GET /works/{work_id}`: Get a single work item.
- `PUT /works/{work_id}`: Update a work item.
- `DELETE /works/{work_id}`: Delete a work item.
- `GET /reports/peer-review`: Get a report of all work items.

## Conflict Handling

The application uses optimistic locking to prevent conflicts. If you try to update a record that has been modified by someone else since you loaded it, you will receive a "Conflict" error. To resolve this, you should refresh the page to get the latest version of the data and then try your update again.
