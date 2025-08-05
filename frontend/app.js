document.addEventListener('DOMContentLoaded', () => {
    const apiUrl = 'http://localhost:8000';
    const workForm = document.getElementById('work-form');
    const workTableBody = document.querySelector('#work-table tbody');
    const workIdInput = document.getElementById('work-id-input');
    const workVersionInput = document.getElementById('work-version-input');
    const cancelEditBtn = document.getElementById('cancel-edit');

    // Fetch and display all work items
    async function fetchWorks() {
        try {
            const response = await fetch(`${apiUrl}/works/`);
            if (!response.ok) {
                throw new Error('Failed to fetch works');
            }
            const works = await response.json();
            workTableBody.innerHTML = ''; // Clear existing rows
            works.forEach(work => {
                const row = document.createElement('tr');
                row.innerHTML = `
                    <td>${work.work_id}</td>
                    <td>${work.client_name}</td>
                    <td>${work.nature_of_work}</td>
                    <td class="action-buttons">
                        <button class="edit-btn" data-id="${work.work_id}">Edit</button>
                        <button class="delete-btn" data-id="${work.work_id}">Delete</button>
                    </td>
                `;
                workTableBody.appendChild(row);
            });
        } catch (error) {
            console.error('Error fetching works:', error);
            alert('Could not fetch work items. Make sure the backend is running.');
        }
    }

    // Handle form submission (Create/Update)
    workForm.addEventListener('submit', async (e) => {
        e.preventDefault();
        const id = workIdInput.value;
        const isUpdating = !!id;

        const workData = {
            work_id: document.getElementById('work-id-field').value,
            client_name: document.getElementById('client-name').value,
            nature_of_work: document.getElementById('nature-of-work').value,
            category_of_work: document.getElementById('category-of-work').value,
            period: document.getElementById('period').value,
            quotation_given: parseFloat(document.getElementById('quotation-given').value),
            amount_billed: parseFloat(document.getElementById('amount-billed').value),
            amount_received: parseFloat(document.getElementById('amount-received').value),
            balance_receivable: parseFloat(document.getElementById('balance-receivable').value),
            work_allotted_to: document.getElementById('work-allotted-to').value,
            udin: document.getElementById('udin').value,
            turnover: parseFloat(document.getElementById('turnover').value) || null,
            net_worth: parseFloat(document.getElementById('net-worth').value) || null,
            borrowings: parseFloat(document.getElementById('borrowings').value) || null,
        };

        if (isUpdating) {
            workData.version = parseInt(workVersionInput.value, 10);
        }

        const url = isUpdating ? `${apiUrl}/works/${id}` : `${apiUrl}/works/`;
        const method = isUpdating ? 'PUT' : 'POST';

        try {
            const response = await fetch(url, {
                method: method,
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(workData),
            });

            if (response.status === 409) {
                alert('Conflict: This record has been updated by someone else. Please refresh and try again.');
                return;
            }

            if (!response.ok) {
                const errorData = await response.json();
                throw new Error(errorData.detail || 'Failed to save work');
            }

            workForm.reset();
            workIdInput.value = '';
            workVersionInput.value = '';
            fetchWorks();
        } catch (error) {
            console.error('Error saving work:', error);
            alert(`Error saving work: ${error.message}`);
        }
    });

    // Handle Edit and Delete buttons
    workTableBody.addEventListener('click', async (e) => {
        const target = e.target;
        const id = target.dataset.id;

        if (target.classList.contains('edit-btn')) {
            // Fetch the full work item and populate the form
            try {
                const response = await fetch(`${apiUrl}/works/${id}`);
                if (!response.ok) throw new Error('Failed to fetch work details');
                const work = await response.json();

                document.getElementById('work-id-input').value = work.work_id;
                document.getElementById('work-version-input').value = work.version;
                document.getElementById('work-id-field').value = work.work_id;
                document.getElementById('client-name').value = work.client_name;
                document.getElementById('nature-of-work').value = work.nature_of_work;
                document.getElementById('category-of-work').value = work.category_of_work;
                document.getElementById('period').value = work.period;
                document.getElementById('quotation-given').value = work.quotation_given;
                document.getElementById('amount-billed').value = work.amount_billed;
                document.getElementById('amount-received').value = work.amount_received;
                document.getElementById('balance-receivable').value = work.balance_receivable;
                document.getElementById('work-allotted-to').value = work.work_allotted_to;
                document.getElementById('udin').value = work.udin;
                document.getElementById('turnover').value = work.turnover;
                document.getElementById('net-worth').value = work.net_worth;
                document.getElementById('borrowings').value = work.borrowings;
            } catch (error) {
                console.error('Error fetching work for edit:', error);
                alert('Could not fetch work details for editing.');
            }
        }

        if (target.classList.contains('delete-btn')) {
            if (confirm('Are you sure you want to delete this work item?')) {
                try {
                    const response = await fetch(`${apiUrl}/works/${id}`, { method: 'DELETE' });
                    if (!response.ok) throw new Error('Failed to delete work');
                    fetchWorks();
                } catch (error) {
                    console.error('Error deleting work:', error);
                    alert('Could not delete work item.');
                }
            }
        }
    });

    // Handle cancel edit button
    cancelEditBtn.addEventListener('click', () => {
        workForm.reset();
        workIdInput.value = '';
        workVersionInput.value = '';
    });

    // Initial fetch
    fetchWorks();
});
