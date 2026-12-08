/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/package prerna.usertracking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

import prerna.usertracking.SecurityAuditEvents.Mapping;

class SecurityAuditEventsUnitTests {

	@Test
	void aCacLoginSuccessBecomesALogin() {
		Mapping mapping = SecurityAuditEvents.map("LOGIN_SUCCESS", true, "CAC login succeeded for A");
		assertEquals(AuditEventType.LOGIN, mapping.type());
		assertEquals(AuditStatus.SUCCESS, mapping.status());
		assertNull(mapping.errorCode());
	}

	@Test
	void aMissingCertificateIsMissingCredentials() {
		Mapping mapping = SecurityAuditEvents.map("LOGIN_FAILURE", false,
				"a CAC/PIV client certificate is required and none was presented");
		assertEquals(AuditEventType.LOGIN_FAILED, mapping.type());
		assertEquals(AuditStatus.FAILURE, mapping.status());
		assertEquals(AuditErrorCode.MISSING_CREDENTIALS, mapping.errorCode());
	}

	@Test
	void aCertificateThatDoesNotParseIsInvalidCredentials() {
		Mapping mapping = SecurityAuditEvents.map("LOGIN_FAILURE", false,
				"a client certificate was presented but did not parse as a valid CAC identity");
		assertEquals(AuditEventType.LOGIN_FAILED, mapping.type());
		assertEquals(AuditErrorCode.INVALID_CREDENTIALS, mapping.errorCode());
	}

	@Test
	void theNameIsCaseInsensitiveAndAnAuditEventTypeNameIsKept() {
		Mapping ok = SecurityAuditEvents.map("login_success", true, null);
		assertEquals(AuditEventType.LOGIN, ok.type());

		Mapping denied = SecurityAuditEvents.map("AUTHORIZATION_DENIED", false, "no");
		assertNotNull(denied);
		assertEquals(AuditEventType.AUTHORIZATION_DENIED, denied.type());
		assertEquals(AuditStatus.FAILURE, denied.status());
	}

	@Test
	void anUnknownOrBlankNameIsNotMapped() {
		assertNull(SecurityAuditEvents.map("NOT_AN_EVENT", true, null));
		assertNull(SecurityAuditEvents.map(" ", true, null));
		assertNull(SecurityAuditEvents.map(null, true, null));
	}
}
