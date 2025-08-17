import React, { useState, useEffect } from 'react';
import { useParams } from 'react-router-dom';
import styled from 'styled-components';
import axios from 'axios';

const Container = styled.div`
  max-width: 1000px;
  margin: 0 auto;
  padding: ${props => props.theme.spacing['2xl']} ${props => props.theme.spacing.md};
`;

const ProfileCard = styled.div`
  background: white;
  border-radius: ${props => props.theme.borderRadius.lg};
  box-shadow: ${props => props.theme.shadows.lg};
  padding: ${props => props.theme.spacing['2xl']};
  margin-bottom: ${props => props.theme.spacing['2xl']};
`;

const Title = styled.h1`
  font-size: 2rem;
  font-weight: 700;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.lg};
  text-align: center;
`;

const Section = styled.div`
  margin-bottom: ${props => props.theme.spacing['2xl']};
`;

const SectionTitle = styled.h2`
  font-size: 1.5rem;
  font-weight: 600;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.lg};
`;

const ProfileDescription = styled.p`
  font-size: 1.1rem;
  line-height: 1.6;
  color: ${props => props.theme.colors.textLight};
  margin-bottom: ${props => props.theme.spacing.lg};
`;

const ArtworkGrid = styled.div`
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(200px, 1fr));
  gap: ${props => props.theme.spacing.lg};
`;

const ArtworkCard = styled.div`
  border-radius: ${props => props.theme.borderRadius.lg};
  overflow: hidden;
  box-shadow: ${props => props.theme.shadows.md};
  transition: transform 0.2s ease;
  
  &:hover {
    transform: translateY(-4px);
  }
`;

const ArtworkImage = styled.img`
  width: 100%;
  height: 150px;
  object-fit: cover;
`;

const ArtworkInfo = styled.div`
  padding: ${props => props.theme.spacing.md};
`;

const ArtworkTitle = styled.h3`
  font-size: 0.9rem;
  font-weight: 600;
  color: ${props => props.theme.colors.text};
  margin-bottom: ${props => props.theme.spacing.xs};
`;

const ArtworkArtist = styled.p`
  font-size: 0.8rem;
  color: ${props => props.theme.colors.textMuted};
`;

const LoadingSpinner = styled.div`
  display: flex;
  justify-content: center;
  align-items: center;
  height: 200px;
  font-size: 1.5rem;
  color: ${props => props.theme.colors.textMuted};
`;

const ErrorMessage = styled.div`
  background: ${props => props.theme.colors.error};
  color: white;
  padding: ${props => props.theme.spacing.md};
  border-radius: ${props => props.theme.borderRadius.md};
  margin-bottom: ${props => props.theme.spacing.lg};
  text-align: center;
`;

const API_BASE_URL = process.env.REACT_APP_API_BASE_URL || 'http://localhost:8000';

const Profile = () => {
  const { sessionId } = useParams();
  const [profile, setProfile] = useState(null);
  const [recommendations, setRecommendations] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  useEffect(() => {
    if (sessionId) {
      loadProfile();
      loadRecommendations();
    }
  }, [sessionId]);

  const loadProfile = async () => {
    try {
      const response = await axios.get(`${API_BASE_URL}/api/profile/${sessionId}`);
      setProfile(response.data);
    } catch (error) {
      console.error('Error loading profile:', error);
      setError('Failed to load your profile. Please try again.');
    }
  };

  const loadRecommendations = async () => {
    try {
      const response = await axios.get(`${API_BASE_URL}/api/recommendations/${sessionId}`);
      setRecommendations(response.data.recommendations?.map(rec => rec.artwork) || []);
    } catch (error) {
      console.error('Error loading recommendations:', error);
      setError('Failed to load recommendations. Please try again.');
    } finally {
      setLoading(false);
    }
  };

  if (loading) {
    return (
      <Container>
        <ProfileCard>
          <LoadingSpinner>Loading your art profile...</LoadingSpinner>
        </ProfileCard>
      </Container>
    );
  }

  if (error) {
    return (
      <Container>
        <ProfileCard>
          <ErrorMessage>{error}</ErrorMessage>
        </ProfileCard>
      </Container>
    );
  }

  return (
    <Container>
      <ProfileCard>
        <Title>Your Art Profile</Title>
        
        {profile && (
          <Section>
            <SectionTitle>Your Art Taste</SectionTitle>
            <ProfileDescription>
              {profile.personality_summary || 'Based on your quiz responses, we\'ve created a personalized profile that captures your unique art preferences.'}
            </ProfileDescription>
          </Section>
        )}

        <Section>
          <SectionTitle>Recommended Artworks</SectionTitle>
          {recommendations.length > 0 ? (
            <ArtworkGrid>
              {recommendations.map((artwork) => (
                <ArtworkCard key={artwork.id}>
                  <ArtworkImage 
                    src={artwork.image_url || '/api/placeholder/200/150'} 
                    alt={artwork.title}
                  />
                  <ArtworkInfo>
                    <ArtworkTitle>{artwork.title}</ArtworkTitle>
                    <ArtworkArtist>{artwork.artist_name || 'Unknown Artist'}</ArtworkArtist>
                  </ArtworkInfo>
                </ArtworkCard>
              ))}
            </ArtworkGrid>
          ) : (
            <ProfileDescription>
              No recommendations available yet. Try taking the quiz again to get personalized artwork suggestions!
            </ProfileDescription>
          )}
        </Section>
      </ProfileCard>
    </Container>
  );
};

export default Profile;
